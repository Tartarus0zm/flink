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
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.messages.EmptyMessageParameters;
import org.apache.flink.runtime.rest.messages.EmptyRequestBody;
import org.apache.flink.runtime.rest.messages.hotupdate.HotUpdateConfigStatusHeaders;
import org.apache.flink.runtime.rest.messages.hotupdate.HotUpdateConfigs;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.TestingRestfulGateway;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests of the {@link HotUpdateConfigStatusHandler}. */
class HotUpdateConfigStatusHandlerTest {
    @Test
    void testOperationSuccess() throws Exception {
        final RestfulGateway gateway =
                createGateway(
                        () ->
                                CompletableFuture.completedFuture(
                                        new HotUpdateConfigs(
                                                Collections.singletonList(
                                                        new HotUpdateConfigs.HotUpdateConfig(
                                                                "abc", "key", "value")))));

        final HotUpdateConfigStatusHandler hotUpdateConfigStatusHandler = createHandler(gateway);

        final CompletableFuture<HotUpdateConfigs> hotUpdateResponseFuture =
                hotUpdateConfigStatusHandler.handleRequest(
                        HandlerRequest.create(
                                EmptyRequestBody.getInstance(),
                                EmptyMessageParameters.getInstance()),
                        gateway);

        assertThat(hotUpdateResponseFuture).isCompleted();
        assertThat(hotUpdateResponseFuture.get().getConfigs())
                .containsExactly(new HotUpdateConfigs.HotUpdateConfig("abc", "key", "value"));
    }

    private static RestfulGateway createGateway(
            Supplier<CompletableFuture<HotUpdateConfigs>> hotUpdateConfigsSupplier) {
        return new TestingRestfulGateway.Builder()
                .setHotUpdateConfigsSupplier(hotUpdateConfigsSupplier)
                .build();
    }

    private static HotUpdateConfigStatusHandler createHandler(RestfulGateway gateway) {
        return new HotUpdateConfigStatusHandler(
                () -> CompletableFuture.completedFuture(gateway),
                Time.hours(1),
                Collections.emptyMap(),
                HotUpdateConfigStatusHeaders.getInstance());
    }
}
