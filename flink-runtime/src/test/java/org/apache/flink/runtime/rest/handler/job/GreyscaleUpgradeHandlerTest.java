/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.runtime.jobgraph.JobVertexID;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.rest.handler.HandlerRequest;
import org.apache.flink.runtime.rest.messages.JobMessageParameters;
import org.apache.flink.runtime.rest.messages.job.GreyscaleUpgradeHeaders;
import org.apache.flink.runtime.rest.messages.job.GreyscaleUpgradeRequestBody;
import org.apache.flink.runtime.rest.messages.job.GreyscaleUpgradeResponseBody;
import org.apache.flink.runtime.webmonitor.RestfulGateway;
import org.apache.flink.runtime.webmonitor.TestingRestfulGateway;
import org.apache.flink.util.ExceptionUtils;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests of the {@link GreyscaleUpgradeHandler}. */
class GreyscaleUpgradeHandlerTest {
    private final String version = "1";
    private final JobVertexID jobVertexID = new JobVertexID();
    private final String userJar = "abc.jar";

    @Test
    void testOperationSuccess() throws Exception {
        final RestfulGateway gateway =
                createGateway(ignore -> CompletableFuture.completedFuture(Acknowledge.get()));

        final GreyscaleUpgradeHandler greyscaleUpgradeHandler = createHandler(gateway);

        final JobMessageParameters messageParameters =
                greyscaleUpgradeHandler.getMessageHeaders().getUnresolvedMessageParameters();

        messageParameters.jobPathParameter.resolve(new JobID());

        final CompletableFuture<GreyscaleUpgradeResponseBody> greyscaleUpgradeFuture =
                greyscaleUpgradeHandler.handleRequest(
                        HandlerRequest.create(
                                new GreyscaleUpgradeRequestBody(
                                        Collections.singletonMap(
                                                jobVertexID, Collections.singletonList(0)),
                                        userJar,
                                        Collections.emptyMap(),
                                        version),
                                messageParameters),
                        gateway);

        assertThat(greyscaleUpgradeFuture).isCompleted();
        assertThat(greyscaleUpgradeFuture.get().message).isEqualTo("none");
        assertThat(greyscaleUpgradeFuture.get().success).isEqualTo(true);
    }

    @Test
    void testOperationFailed() throws Exception {
        CompletableFuture<Acknowledge> future = new CompletableFuture<>();
        RuntimeException exception = new RuntimeException("Expected exception");
        future.completeExceptionally(exception);
        final RestfulGateway gateway = createGateway(ignore -> future);

        final GreyscaleUpgradeHandler greyscaleUpgradeHandler = createHandler(gateway);

        final JobMessageParameters messageParameters =
                greyscaleUpgradeHandler.getMessageHeaders().getUnresolvedMessageParameters();

        messageParameters.jobPathParameter.resolve(new JobID());

        final CompletableFuture<GreyscaleUpgradeResponseBody> greyscaleUpgradeFuture =
                greyscaleUpgradeHandler.handleRequest(
                        HandlerRequest.create(
                                new GreyscaleUpgradeRequestBody(
                                        Collections.singletonMap(
                                                jobVertexID, Collections.singletonList(0)),
                                        userJar,
                                        Collections.emptyMap(),
                                        version),
                                messageParameters),
                        gateway);

        assertThat(greyscaleUpgradeFuture).isCompleted();
        assertThat(greyscaleUpgradeFuture.get().message)
                .isEqualTo(ExceptionUtils.stringifyException(exception));
        assertThat(greyscaleUpgradeFuture.get().success).isEqualTo(false);
    }

    private static RestfulGateway createGateway(
            Function<
                            Tuple5<
                                    JobID,
                                    String,
                                    Map<JobVertexID, List<Integer>>,
                                    Map<String, String>,
                                    String>,
                            CompletableFuture<Acknowledge>>
                    greyUpgradeFunction) {
        return new TestingRestfulGateway.Builder()
                .setGreyscaleUpgradeJobFunction(greyUpgradeFunction)
                .build();
    }

    private static GreyscaleUpgradeHandler createHandler(RestfulGateway gateway) {
        return new GreyscaleUpgradeHandler(
                () -> CompletableFuture.completedFuture(gateway),
                Time.hours(1),
                Collections.emptyMap(),
                GreyscaleUpgradeHeaders.getInstance());
    }
}
