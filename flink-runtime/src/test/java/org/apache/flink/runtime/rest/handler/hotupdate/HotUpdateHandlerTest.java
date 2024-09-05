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

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.ConfigConstants;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.handler.RestHandlerException;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.hotupdate.HotUpdateHeaders;
import org.apache.flink.runtime.rest.messages.hotupdate.HotUpdateMessageParameters;
import org.apache.flink.runtime.rest.messages.hotupdate.HotUpdateResponseBody;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.TestingRestfulGateway;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests of the {@link HotUpdateHandler}. */
public class HotUpdateHandlerTest {
    @Test
    void testUnsupportedKey() throws Exception {
        final RestfulGateway gateway =
                createGateway(ignore -> CompletableFuture.completedFuture(Acknowledge.get()));

        final HotUpdateHandler hotUpdateHandler = createHandler(gateway);

        final HotUpdateMessageParameters messageParameters =
                hotUpdateHandler.getMessageHeaders().getUnresolvedMessageParameters();

        messageParameters.scopeIdQueryParameter.resolve(
                Collections.singletonList(new JobID().toHexString()));
        messageParameters.keyQueryParameter.resolve(Collections.singletonList("key"));
        messageParameters.valueQueryParameter.resolve(Collections.singletonList("value"));

        assertThatThrownBy(
                        () ->
                                hotUpdateHandler.handleRequest(
                                        HandlerRequest.create(
                                                EmptyRequestBody.getInstance(), messageParameters),
                                        gateway))
                .isInstanceOf(RestHandlerException.class);
    }

    @Test
    void testOperationSuccess() throws Exception {
        final RestfulGateway gateway =
                createGateway(ignore -> CompletableFuture.completedFuture(Acknowledge.get()));

        final HotUpdateHandler hotUpdateHandler = createHandler(gateway);

        final HotUpdateMessageParameters messageParameters =
                hotUpdateHandler.getMessageHeaders().getUnresolvedMessageParameters();

        messageParameters.scopeIdQueryParameter.resolve(
                Collections.singletonList(new JobID().toHexString()));
        messageParameters.keyQueryParameter.resolve(
                Collections.singletonList(HotUpdateType.ARCHIVE_JOB.getName()));
        messageParameters.valueQueryParameter.resolve(Collections.singletonList("value"));

        final CompletableFuture<HotUpdateResponseBody> hotUpdateResponseFuture =
                hotUpdateHandler.handleRequest(
                        HandlerRequest.create(EmptyRequestBody.getInstance(), messageParameters),
                        gateway);

        assertThat(hotUpdateResponseFuture).isCompleted();
        assertThat(hotUpdateResponseFuture.get().content).isNotEmpty();
    }

    @Test
    void testOperationFailed() throws Exception {
        CompletableFuture<Acknowledge> future = new CompletableFuture<>();
        RuntimeException exception = new RuntimeException("Expected exception");
        future.completeExceptionally(exception);
        final RestfulGateway gateway = createGateway(ignore -> future);

        final HotUpdateHandler hotUpdateHandler = createHandler(gateway);

        final HotUpdateMessageParameters messageParameters =
                hotUpdateHandler.getMessageHeaders().getUnresolvedMessageParameters();

        messageParameters.scopeIdQueryParameter.resolve(
                Collections.singletonList(new JobID().toHexString()));
        messageParameters.keyQueryParameter.resolve(
                Collections.singletonList(ConfigConstants.DEFAULT_DYNAMIC_CONF_PREFIX + "key"));
        messageParameters.valueQueryParameter.resolve(Collections.singletonList("value"));

        final CompletableFuture<HotUpdateResponseBody> hotUpdateResponseFuture =
                hotUpdateHandler.handleRequest(
                        HandlerRequest.create(EmptyRequestBody.getInstance(), messageParameters),
                        gateway);

        assertThat(hotUpdateResponseFuture).isCompletedExceptionally();
    }

    private static RestfulGateway createGateway(
            Function<Tuple3<String, String, String>, CompletableFuture<Acknowledge>>
                    hotUpdateConfigFunction) {
        return new TestingRestfulGateway.Builder()
                .setHotUpdateConfigFunction(hotUpdateConfigFunction)
                .build();
    }

    private static HotUpdateHandler createHandler(RestfulGateway gateway) {
        return new HotUpdateHandler(
                () -> CompletableFuture.completedFuture(gateway),
                Time.hours(1),
                Collections.emptyMap(),
                HotUpdateHeaders.getInstance());
    }
}
