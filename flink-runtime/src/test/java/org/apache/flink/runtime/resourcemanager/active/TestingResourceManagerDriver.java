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

package org.apache.flink.runtime.resourcemanager.active;

import org.apache.flink.runtime.blocklist.BlockedNodeRetriever;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessSpec;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.TestingWorkerNode;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.concurrent.ScheduledExecutor;
import org.apache.flink.util.function.BiConsumerWithException;
import org.apache.flink.util.function.TriFunctionWithException;

import javax.annotation.Nullable;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;

/** Testing implementation of {@link ResourceManagerDriver}. */
public class TestingResourceManagerDriver implements ResourceManagerDriver<TestingWorkerNode> {

    private final TriFunctionWithException<
                    ResourceEventHandler<TestingWorkerNode>,
                    ScheduledExecutor,
                    Executor,
                    Void,
                    Exception>
            initializeFunction;
    private final BiConsumerWithException<ApplicationStatus, String, Exception>
            deregisterApplicationConsumer;
    private final Function<TaskExecutorProcessSpec, CompletableFuture<TestingWorkerNode>>
            requestResourceFunction;
    private final Consumer<TestingWorkerNode> releaseResourceConsumer;
    private final BiFunction<ResourceID, String, Boolean> tryCompletePendingRequestFunction;

    private TestingResourceManagerDriver(
            final TriFunctionWithException<
                            ResourceEventHandler<TestingWorkerNode>,
                            ScheduledExecutor,
                            Executor,
                            Void,
                            Exception>
                    initializeFunction,
            final BiConsumerWithException<ApplicationStatus, String, Exception>
                    deregisterApplicationConsumer,
            final Function<TaskExecutorProcessSpec, CompletableFuture<TestingWorkerNode>>
                    requestResourceFunction,
            final Consumer<TestingWorkerNode> releaseResourceConsumer,
            final BiFunction<ResourceID, String, Boolean> tryCompletePendingRequestFunction) {
        this.initializeFunction = Preconditions.checkNotNull(initializeFunction);
        this.deregisterApplicationConsumer =
                Preconditions.checkNotNull(deregisterApplicationConsumer);
        this.requestResourceFunction = Preconditions.checkNotNull(requestResourceFunction);
        this.releaseResourceConsumer = Preconditions.checkNotNull(releaseResourceConsumer);
        this.tryCompletePendingRequestFunction =
                Preconditions.checkNotNull(tryCompletePendingRequestFunction);
    }

    @Override
    public void initialize(
            ResourceEventHandler<TestingWorkerNode> resourceEventHandler,
            ScheduledExecutor mainThreadExecutor,
            Executor ioExecutor,
            BlockedNodeRetriever blockedNodeRetriever)
            throws Exception {
        initializeFunction.apply(resourceEventHandler, mainThreadExecutor, ioExecutor);
    }

    @Override
    public void terminate() {
        // noop
    }

    @Override
    public void deregisterApplication(
            ApplicationStatus finalStatus, @Nullable String optionalDiagnostics) throws Exception {
        deregisterApplicationConsumer.accept(finalStatus, optionalDiagnostics);
    }

    @Override
    public CompletableFuture<TestingWorkerNode> requestResource(
            TaskExecutorProcessSpec taskExecutorProcessSpec) {
        return requestResourceFunction.apply(taskExecutorProcessSpec);
    }

    @Override
    public void releaseResource(TestingWorkerNode worker) {
        releaseResourceConsumer.accept(worker);
    }

    @Override
    public boolean tryCompletePendingRequest(ResourceID resourceId, String nodeId) {
        return tryCompletePendingRequestFunction.apply(resourceId, nodeId);
    }

    public static class Builder {
        private TriFunctionWithException<
                        ResourceEventHandler<TestingWorkerNode>,
                        ScheduledExecutor,
                        Executor,
                        Void,
                        Exception>
                initializeFunction = (ignore1, ignore2, ignore3) -> null;

        private BiConsumerWithException<ApplicationStatus, String, Exception>
                deregisterApplicationConsumer = (ignore1, ignore2) -> {};

        private Function<TaskExecutorProcessSpec, CompletableFuture<TestingWorkerNode>>
                requestResourceFunction =
                        (ignore) ->
                                CompletableFuture.completedFuture(
                                        new TestingWorkerNode(ResourceID.generate()));

        private Consumer<TestingWorkerNode> releaseResourceConsumer = (ignore) -> {};

        private BiFunction<ResourceID, String, Boolean> tryCompletePendingRequestFunction =
                (ignore1, ignore2) -> false;

        public Builder setInitializeFunction(
                TriFunctionWithException<
                                ResourceEventHandler<TestingWorkerNode>,
                                ScheduledExecutor,
                                Executor,
                                Void,
                                Exception>
                        initializeFunction) {
            this.initializeFunction = Preconditions.checkNotNull(initializeFunction);
            return this;
        }

        public Builder setDeregisterApplicationConsumer(
                BiConsumerWithException<ApplicationStatus, String, Exception>
                        deregisterApplicationConsumer) {
            this.deregisterApplicationConsumer =
                    Preconditions.checkNotNull(deregisterApplicationConsumer);
            return this;
        }

        public Builder setRequestResourceFunction(
                Function<TaskExecutorProcessSpec, CompletableFuture<TestingWorkerNode>>
                        requestResourceFunction) {
            this.requestResourceFunction = Preconditions.checkNotNull(requestResourceFunction);
            return this;
        }

        public Builder setReleaseResourceConsumer(
                Consumer<TestingWorkerNode> releaseResourceConsumer) {
            this.releaseResourceConsumer = Preconditions.checkNotNull(releaseResourceConsumer);
            return this;
        }

        public Builder setTryCompletePendingRequestFunction(
                BiFunction<ResourceID, String, Boolean> tryCompletePendingRequestFunction) {
            this.tryCompletePendingRequestFunction =
                    Preconditions.checkNotNull(tryCompletePendingRequestFunction);
            return this;
        }

        public TestingResourceManagerDriver build() {
            return new TestingResourceManagerDriver(
                    initializeFunction,
                    deregisterApplicationConsumer,
                    requestResourceFunction,
                    releaseResourceConsumer,
                    tryCompletePendingRequestFunction);
        }
    }
}
