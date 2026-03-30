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

package org.apache.flink.kubernetes;

import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.core.testutils.FlinkAssertions;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.configuration.KubernetesResourceManagerDriverConfiguration;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClient;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClient.WatchCallbackHandler;
import org.apache.flink.kubernetes.kubeclient.TestingFlinkKubeClient;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesJobSchedulePolicy;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesPod;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesTaskGroup;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesTooOldResourceVersionException;
import org.apache.flink.kubernetes.kubeclient.resources.TestingKubernetesPod;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessSpec;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.operators.testutils.ExpectedTestException;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.active.ResourceManagerDriver;
import org.apache.flink.runtime.resourcemanager.active.ResourceManagerDriverTestBase;
import org.apache.flink.runtime.testutils.CommonTestUtils;
import org.apache.flink.util.concurrent.FutureUtils;

import com.kuaishou.dataarch.kawi.client.JobSchedulePolicyOperation;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.ResourceRequirements;
import io.fabric8.kubernetes.client.KubernetesClientException;
import org.junit.jupiter.api.Test;
import vo.io.kwai.batch.v1alpha1.TaskGroup;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/** Tests for {@link KubernetesResourceManagerDriver}. */
class KubernetesResourceManagerDriverTest
        extends ResourceManagerDriverTestBase<KubernetesWorkerNode> {

    private static final String CLUSTER_ID = "testing-flink-cluster";
    private static final KubernetesResourceManagerDriverConfiguration
            KUBERNETES_RESOURCE_MANAGER_CONFIGURATION =
                    new KubernetesResourceManagerDriverConfiguration(
                            CLUSTER_ID,
                            "localhost:9000",
                            WorkerResourceSpec.fromTaskExecutorProcessSpec(
                                    TASK_EXECUTOR_PROCESS_SPEC));

    @Test
    void testCancelRequestedResource() throws Exception {
        new Context() {
            {
                final CompletableFuture<KubernetesPod> createPodFuture = new CompletableFuture<>();
                final CompletableFuture<Void> createTaskManagerPodFuture =
                        new CompletableFuture<>();
                final CompletableFuture<String> stopPodFuture = new CompletableFuture<>();

                flinkKubeClientBuilder
                        .setCreateTaskManagerPodFunction(
                                (pod) -> {
                                    createPodFuture.complete(pod);
                                    return createTaskManagerPodFuture;
                                })
                        .setStopPodFunction(
                                (podName) -> {
                                    stopPodFuture.complete(podName);
                                    return FutureUtils.completedVoidFuture();
                                });

                runTest(
                        () -> {
                            // request new pod and then cancel it.
                            runInMainThread(
                                    () -> {
                                        CompletableFuture<KubernetesWorkerNode> requestFuture =
                                                getDriver()
                                                        .requestResource(
                                                                TASK_EXECUTOR_PROCESS_SPEC);
                                        requestFuture.cancel(true);
                                    });

                            KubernetesPod kubernetesPod =
                                    createPodFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
                            final KubernetesPod pod =
                                    new TestingKubernetesPod(kubernetesPod.getName(), false, true);

                            assertThat(stopPodFuture.isDone()).isFalse();
                            runInMainThread(() -> createTaskManagerPodFuture.complete(null));
                            // pod should be stopped when create pod rpc finished.
                            final CompletableFuture<Void> validationFuture =
                                    stopPodFuture.thenAccept(
                                            (podName) ->
                                                    assertThat(podName).isEqualTo(pod.getName()));
                            validationFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
                        });
            }
        };
    }

    @Test
    void testOnPodAdded() throws Exception {
        new Context() {
            {
                final CompletableFuture<KubernetesPod> createPodFuture = new CompletableFuture<>();
                final CompletableFuture<KubernetesWorkerNode> requestResourceFuture =
                        new CompletableFuture<>();

                flinkKubeClientBuilder.setCreateTaskManagerPodFunction(
                        (pod) -> {
                            createPodFuture.complete(pod);
                            return FutureUtils.completedVoidFuture();
                        });

                runTest(
                        () -> {
                            // request new pod
                            runInMainThread(
                                    () ->
                                            getDriver()
                                                    .requestResource(TASK_EXECUTOR_PROCESS_SPEC)
                                                    .thenAccept(requestResourceFuture::complete));
                            final KubernetesPod pod =
                                    new TestingKubernetesPod(
                                            createPodFuture
                                                    .get(TIMEOUT_SEC, TimeUnit.SECONDS)
                                                    .getName(),
                                            true,
                                            false);

                            // prepare validation:
                            // - complete requestResourceFuture in main thread with correct
                            // KubernetesWorkerNode
                            final CompletableFuture<Void> validationFuture =
                                    requestResourceFuture.thenAccept(
                                            (workerNode) -> {
                                                validateInMainThread();
                                                assertThat(workerNode.getResourceID())
                                                        .asString()
                                                        .isEqualTo(pod.getName());
                                                assertThat(workerNode.getNodeId())
                                                        .isEqualTo("node");
                                            });

                            // send onAdded event
                            getPodCallbackHandler().onAdded(Collections.singletonList(pod));

                            // make sure finishing validation
                            validationFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
                        });
            }
        };
    }

    @Test
    void testOnPodModified() throws Exception {
        new Context() {
            {
                testOnPodTerminated((pod) -> getPodCallbackHandler().onModified(pod));
            }
        };
    }

    @Test
    void testOnPodDeleted() throws Exception {
        new Context() {
            {
                testOnPodTerminated((pod) -> getPodCallbackHandler().onDeleted(pod));
            }
        };
    }

    @Test
    void testOnPodDeletedBeforeScheduled() throws Exception {
        new Context() {
            {
                // If the pod is deleted during the pending phase, we cannot detect the pod is
                // terminated because its status won't be updated, but should handle the deleted
                // event
                testOnPodTerminated((pod) -> getPodCallbackHandler().onDeleted(pod), false, false);
            }
        };
    }

    @Test
    void testOnError() throws Exception {
        new Context() {
            {
                testOnPodTerminated((pod) -> getPodCallbackHandler().onError(pod));
            }
        };
    }

    @Test
    void testFatalHandleError() throws Exception {
        new Context() {
            {
                final CompletableFuture<Throwable> onErrorFuture = new CompletableFuture<>();
                resourceEventHandlerBuilder.setOnErrorConsumer(onErrorFuture::complete);

                runTest(
                        () -> {
                            final Throwable testingError = new Throwable("testing error");
                            getPodCallbackHandler().handleError(testingError);
                            assertThat(onErrorFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS))
                                    .isEqualTo(testingError);
                        });
            }
        };
    }

    @Test
    void testKubernetesExceptionHandling() throws Exception {
        new Context() {
            {
                runTest(
                        () ->
                                FlinkAssertions.assertThatFuture(
                                                runInMainThread(
                                                        () -> {
                                                            getDriver()
                                                                    .requestResource(
                                                                            TASK_EXECUTOR_PROCESS_SPEC)
                                                                    .completeExceptionally(
                                                                            new CompletionException(
                                                                                    new KubernetesClientException(
                                                                                            "test")));
                                                        }))
                                        .eventuallySucceeds());
            }
        };
    }

    @Test
    void testRecoverPreviousAttemptWorkersPodTerminated() throws Exception {
        new Context() {
            {
                final KubernetesPod previousAttemptPod =
                        new TestingKubernetesPod(CLUSTER_ID + "-taskmanager-1-1", true, true);
                final CompletableFuture<String> stopPodFuture = new CompletableFuture<>();
                final CompletableFuture<Collection<KubernetesWorkerNode>> recoveredWorkersFuture =
                        new CompletableFuture<>();

                flinkKubeClientBuilder
                        .setGetPodsWithLabelsFunction(
                                (ignore) -> Collections.singletonList(previousAttemptPod))
                        .setStopPodFunction(
                                (podName) -> {
                                    stopPodFuture.complete(podName);
                                    return FutureUtils.completedVoidFuture();
                                });

                resourceEventHandlerBuilder.setOnPreviousAttemptWorkersRecoveredConsumer(
                        recoveredWorkersFuture::complete);

                runTest(
                        () -> {
                            // validate the terminated pod from previous attempt is not recovered
                            // and is removed
                            assertThat(recoveredWorkersFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS))
                                    .isEmpty();
                            assertThat(stopPodFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS))
                                    .isEqualTo(previousAttemptPod.getName());
                        });
            }
        };
    }

    @Test
    void testNewWatchCreationWhenKubernetesTooOldResourceVersionException() throws Exception {
        new Context() {
            {
                runTest(
                        () -> {
                            getPodCallbackHandler()
                                    .handleError(
                                            new KubernetesTooOldResourceVersionException(
                                                    new Exception("too old resource version")));
                            // Verify the old watch is closed and a new one is created
                            CommonTestUtils.waitUntilCondition(() -> getPodsWatches().size() == 2);
                            assertThat(getPodsWatches().get(0).isClosed()).isTrue();
                            assertThat(getPodsWatches().get(1).isClosed()).isFalse();
                        });
            }
        };
    }

    @Test
    public void testThrowExceptionWhenWatchPodsFailInInitializing() throws Exception {
        new Context() {
            {
                assertThatThrownBy(
                                () -> {
                                    flinkKubeClientBuilder.setWatchPodsAndDoCallbackFunction(
                                            (ignore1, ignore2) -> {
                                                throw new ExpectedTestException();
                                            });
                                    runTest(() -> {});
                                })
                        .isInstanceOf(ExpectedTestException.class);
            }
        };
    }

    @Test
    void testThrowExceptionWhenWatchPodsFailInHandlingError() throws Exception {
        new Context() {
            {
                final CompletableFuture<Throwable> onErrorFuture = new CompletableFuture<>();
                resourceEventHandlerBuilder.setOnErrorConsumer(onErrorFuture::complete);
                final CompletableFuture<Void> initWatchFuture = new CompletableFuture<>();
                final ExpectedTestException testingError = new ExpectedTestException();
                flinkKubeClientBuilder.setWatchPodsAndDoCallbackFunction(
                        (ignore, handler) -> {
                            if (initWatchFuture.isDone()) {
                                throw testingError;
                            } else {
                                initWatchFuture.complete(null);
                                getSetWatchPodsAndDoCallbackFuture().complete(handler);
                                return new TestingFlinkKubeClient.MockKubernetesWatch();
                            }
                        });
                runTest(
                        () -> {
                            getPodCallbackHandler().handleError(testingError);
                            assertThat(onErrorFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS))
                                    .isEqualTo(testingError);
                        });
            }
        };
    }

    @Test
    void testInformerModeInitializationAndTermination() throws Exception {
        new Context() {
            {
                runTest(
                        () -> {
                            assertThat(getPodCallbackHandler()).isNotNull();
                            assertThat(getPodInformers()).hasSize(1);
                            assertThat(getPodInformers().get(0).isClosed()).isFalse();
                        });
            }

            @Override
            protected void prepareRunTest() {
                super.prepareRunTest();
                flinkConfig.set(
                        KubernetesConfigOptions.POD_WATCHER_TYPE,
                        KubernetesConfigOptions.PodWatcherType.INFORMER);
            }
        };
    }

    @Test
    void testInformerModeRequestResourceAndPodScheduled() throws Exception {
        new Context() {
            {
                final CompletableFuture<KubernetesPod> createPodFuture = new CompletableFuture<>();
                final CompletableFuture<KubernetesWorkerNode> requestResourceFuture =
                        new CompletableFuture<>();

                flinkKubeClientBuilder.setCreateTaskManagerPodFunction(
                        (pod) -> {
                            createPodFuture.complete(pod);
                            return FutureUtils.completedVoidFuture();
                        });

                runTest(
                        () -> {
                            runInMainThread(
                                    () ->
                                            getDriver()
                                                    .requestResource(TASK_EXECUTOR_PROCESS_SPEC)
                                                    .thenAccept(requestResourceFuture::complete));
                            final KubernetesPod pod =
                                    new TestingKubernetesPod(
                                            createPodFuture
                                                    .get(TIMEOUT_SEC, TimeUnit.SECONDS)
                                                    .getName(),
                                            true,
                                            false);

                            final CompletableFuture<Void> validationFuture =
                                    requestResourceFuture.thenAccept(
                                            (workerNode) -> {
                                                assertThat(workerNode.getResourceID())
                                                        .asString()
                                                        .isEqualTo(pod.getName());
                                            });

                            getPodCallbackHandler().onAdded(Collections.singletonList(pod));

                            validationFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
                        });
            }

            @Override
            protected void prepareRunTest() {
                super.prepareRunTest();
                flinkConfig.set(
                        KubernetesConfigOptions.POD_WATCHER_TYPE,
                        KubernetesConfigOptions.PodWatcherType.INFORMER);
            }
        };
    }

    @Test
    void testInformerModePodTerminated() throws Exception {
        new Context() {
            {
                final CompletableFuture<ResourceID> terminatedWorkerFuture =
                        new CompletableFuture<>();
                resourceEventHandlerBuilder.setOnWorkerTerminatedConsumer(
                        (resourceId, diagnostics) -> terminatedWorkerFuture.complete(resourceId));

                runTest(
                        () -> {
                            final String podName = CLUSTER_ID + "-taskmanager-1-1";
                            getPodCallbackHandler()
                                    .onModified(
                                            Collections.singletonList(
                                                    new TestingKubernetesPod(
                                                            podName, false, true)));

                            assertThat(terminatedWorkerFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS))
                                    .asString()
                                    .isEqualTo(podName);
                            assertThat(getStopPodFuture().get(TIMEOUT_SEC, TimeUnit.SECONDS))
                                    .isEqualTo(podName);
                        });
            }

            @Override
            protected void prepareRunTest() {
                super.prepareRunTest();
                flinkConfig.set(
                        KubernetesConfigOptions.POD_WATCHER_TYPE,
                        KubernetesConfigOptions.PodWatcherType.INFORMER);
            }
        };
    }

    @Test
    void testUpdateBlocklist() throws Exception {
        new Context() {
            {
                final Set<String> blockedNodes = new HashSet<>();
                setBlockedNodeRetriever(() -> blockedNodes);
                runTest(
                        () -> {
                            blockedNodes.addAll(Arrays.asList("node1", "node2", "node3"));
                            runInMainThread(
                                            () ->
                                                    getDriver()
                                                            .requestResource(
                                                                    TASK_EXECUTOR_PROCESS_SPEC))
                                    .get();
                            assertThat(
                                            flinkKubeClient
                                                    .getJobSchedulePolicy(CLUSTER_ID)
                                                    .get()
                                                    .getExcludeNodes())
                                    .containsExactlyInAnyOrder("node1", "node2", "node3");
                            blockedNodes.remove("node1");
                            runInMainThread(
                                            () ->
                                                    getDriver()
                                                            .requestResource(
                                                                    TASK_EXECUTOR_PROCESS_SPEC))
                                    .get();
                            assertThat(
                                            flinkKubeClient
                                                    .getJobSchedulePolicy(CLUSTER_ID)
                                                    .get()
                                                    .getExcludeNodes())
                                    .containsExactlyInAnyOrder("node2", "node3");
                        });
            }
        };
    }

    @Test
    void testOnExpectedWorkerCountUpdated_patchesAnnotationWhenTaskGroupOnServer()
            throws Exception {
        // In UnitedJob (TaskGroup) mode, when the TaskGroup is already on the server
        // (isFromServer=true - simulated via recoverTaskGroupsFromPreviousAttempts),
        // calling onExpectedWorkerCountUpdated() should trigger createOrPatchTaskGroup
        // with the expected-replicas annotation set to the new count.
        new Context() {
            {
                // 1. Enable TaskGroup mode
                flinkConfig.set(
                        KubernetesConfigOptions.JOB_MANAGER_COMPONENT_TYPE,
                        KubernetesConfigOptions.JobManagerComponentType.UnitedJob);

                // 2. Build a pre-existing TaskGroup with isFromServer=true
                //    (simulates a recovered TaskGroup from a previous attempt)
                final String taskGroupName = CLUSTER_ID + "-taskgroup";
                TaskGroup existingTg = new TaskGroup();
                existingTg.setMetadata(new ObjectMetaBuilder().withName(taskGroupName).build());
                KubernetesTaskGroup serverTaskGroup = new KubernetesTaskGroup(existingTg, true);

                final CompletableFuture<KubernetesTaskGroup> patchedTaskGroupFuture =
                        new CompletableFuture<>();

                // 3. Wire up mock functions
                flinkKubeClientBuilder
                        .setGetTaskGroupsWithLabelsFunction(
                                (labels) -> Collections.singletonList(serverTaskGroup))
                        .setCreateOrPatchTaskGroupFunction(
                                (tg) -> {
                                    patchedTaskGroupFuture.complete(tg);
                                    return FutureUtils.completedVoidFuture();
                                });

                runTest(
                        () -> {
                            // 4. Call onExpectedWorkerCountUpdated inside main thread
                            runInMainThread(() -> getDriver().onExpectedWorkerCountUpdated(4))
                                    .get(TIMEOUT_SEC, TimeUnit.SECONDS);

                            // 5. Verify createOrPatchTaskGroup was called with correct annotation
                            final KubernetesTaskGroup patched =
                                    patchedTaskGroupFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
                            assertThat(
                                            patched.getAnnotations()
                                                    .get(Constants.ANNOTATION_EXPECTED_REPLICAS))
                                    .isEqualTo("4");
                        });
            }
        };
    }

    @Test
    void testOnExpectedWorkerCountUpdated_noPatch_whenNotTaskGroupMode() throws Exception {
        // In standard Deployment mode (non-TaskGroup), onExpectedWorkerCountUpdated
        // should NOT trigger createOrPatchTaskGroup.
        new Context() {
            {
                // Default mode is Deployment - no JOB_MANAGER_COMPONENT_TYPE override needed
                final CompletableFuture<KubernetesTaskGroup> patchedTaskGroupFuture =
                        new CompletableFuture<>();
                flinkKubeClientBuilder.setCreateOrPatchTaskGroupFunction(
                        (tg) -> {
                            patchedTaskGroupFuture.complete(tg);
                            return FutureUtils.completedVoidFuture();
                        });

                runTest(
                        () -> {
                            runInMainThread(() -> getDriver().onExpectedWorkerCountUpdated(4))
                                    .get(TIMEOUT_SEC, TimeUnit.SECONDS);

                            // createOrPatchTaskGroup should NOT have been called
                            assertThat(patchedTaskGroupFuture).isNotDone();
                        });
            }
        };
    }

    @Test
    void testOnExpectedWorkerCountUpdated_noDuplicatePatch_whenCountUnchanged() throws Exception {
        // In TaskGroup mode with a server-side TaskGroup, calling onExpectedWorkerCountUpdated
        // with the same count twice should only trigger one patch (idempotency).
        new Context() {
            {
                flinkConfig.set(
                        KubernetesConfigOptions.JOB_MANAGER_COMPONENT_TYPE,
                        KubernetesConfigOptions.JobManagerComponentType.UnitedJob);

                final String taskGroupName = CLUSTER_ID + "-taskgroup";
                TaskGroup existingTg = new TaskGroup();
                existingTg.setMetadata(new ObjectMetaBuilder().withName(taskGroupName).build());
                KubernetesTaskGroup serverTaskGroup = new KubernetesTaskGroup(existingTg, true);

                final List<KubernetesTaskGroup> patchedGroups = new ArrayList<>();
                flinkKubeClientBuilder
                        .setGetTaskGroupsWithLabelsFunction(
                                (labels) -> Collections.singletonList(serverTaskGroup))
                        .setCreateOrPatchTaskGroupFunction(
                                (tg) -> {
                                    patchedGroups.add(tg);
                                    return FutureUtils.completedVoidFuture();
                                });

                runTest(
                        () -> {
                            // First call: should patch
                            runInMainThread(() -> getDriver().onExpectedWorkerCountUpdated(3))
                                    .get(TIMEOUT_SEC, TimeUnit.SECONDS);

                            // Wait for the async patch callback to run on main thread
                            Thread.sleep(100);

                            // Second call with same count: should NOT patch again
                            runInMainThread(() -> getDriver().onExpectedWorkerCountUpdated(3))
                                    .get(TIMEOUT_SEC, TimeUnit.SECONDS);

                            Thread.sleep(100);

                            // Only one patch should have been issued
                            assertThat(patchedGroups).hasSize(1);
                            assertThat(
                                            patchedGroups
                                                    .get(0)
                                                    .getAnnotations()
                                                    .get(Constants.ANNOTATION_EXPECTED_REPLICAS))
                                    .isEqualTo("3");
                        });
            }
        };
    }

    @Override
    protected ResourceManagerDriverTestBase<KubernetesWorkerNode>.Context createContext() {
        return new Context();
    }

    private class Context extends ResourceManagerDriverTestBase<KubernetesWorkerNode>.Context {
        private final KubernetesPod previousAttemptPod =
                new TestingKubernetesPod(CLUSTER_ID + "-taskmanager-1-1");

        private final CompletableFuture<WatchCallbackHandler<KubernetesPod>>
                setWatchPodsAndDoCallbackFuture = new CompletableFuture<>();
        private final CompletableFuture<Void> closeKubernetesWatchFuture =
                new CompletableFuture<>();

        private final List<TestingFlinkKubeClient.MockKubernetesWatch> podsWatches =
                new ArrayList<>();
        private final List<TestingFlinkKubeClient.MockKubernetesPodSharedInformer> podInformers =
                new ArrayList<>();
        private final CompletableFuture<String> stopAndCleanupClusterFuture =
                new CompletableFuture<>();
        private final CompletableFuture<KubernetesPod> createTaskManagerPodFuture =
                new CompletableFuture<>();
        private final CompletableFuture<String> stopPodFuture = new CompletableFuture<>();

        private KubernetesJobSchedulePolicy kubernetesJobSchedulePolicy =
                new KubernetesJobSchedulePolicy(
                        JobSchedulePolicyOperation.createJobSchedulePolicy(CLUSTER_ID));

        final TestingFlinkKubeClient.Builder flinkKubeClientBuilder =
                TestingFlinkKubeClient.builder()
                        .setWatchPodsAndDoCallbackFunction(
                                (ignore, handler) -> {
                                    setWatchPodsAndDoCallbackFuture.complete(handler);
                                    final TestingFlinkKubeClient.MockKubernetesWatch watch =
                                            new TestingFlinkKubeClient.MockKubernetesWatch() {
                                                @Override
                                                public void close() {
                                                    super.close();
                                                    closeKubernetesWatchFuture.complete(null);
                                                }
                                            };
                                    podsWatches.add(watch);
                                    return watch;
                                })
                        .setWatchPodsWithInformerFunction(
                                (ignore, handler) -> {
                                    setWatchPodsAndDoCallbackFuture.complete(handler);
                                    final TestingFlinkKubeClient.MockKubernetesPodSharedInformer
                                            informer =
                                                    new TestingFlinkKubeClient
                                                            .MockKubernetesPodSharedInformer() {
                                                        @Override
                                                        public void close() {
                                                            super.close();
                                                            closeKubernetesWatchFuture.complete(
                                                                    null);
                                                        }
                                                    };
                                    podInformers.add(informer);
                                    return informer;
                                })
                        .setStopAndCleanupClusterConsumer(stopAndCleanupClusterFuture::complete)
                        .setCreateTaskManagerPodFunction(
                                (pod) -> {
                                    createTaskManagerPodFuture.complete(pod);
                                    getPodCallbackHandler()
                                            .onAdded(
                                                    Collections.singletonList(
                                                            new TestingKubernetesPod(
                                                                    pod.getName(), true, false)));
                                    return FutureUtils.completedVoidFuture();
                                })
                        .setStopPodFunction(
                                (podName) -> {
                                    stopPodFuture.complete(podName);
                                    return FutureUtils.completedVoidFuture();
                                })
                        .setGetJobSchedulePolicyFunction(
                                (ignore) -> Optional.ofNullable(kubernetesJobSchedulePolicy))
                        .setUpdateJobSchedulePolicyFunction(
                                (updateJobSchedulePolicy) -> {
                                    kubernetesJobSchedulePolicy = updateJobSchedulePolicy;
                                    CompletableFuture<Void> result = new CompletableFuture<>();
                                    result.complete(null);
                                    return result;
                                });

        protected TestingFlinkKubeClient flinkKubeClient;

        FlinkKubeClient.WatchCallbackHandler<KubernetesPod> getPodCallbackHandler() {
            try {
                return setWatchPodsAndDoCallbackFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
            } catch (Exception e) {
                fail("Cannot get WatchCallbackHandler, cause: " + e.getMessage());
            }
            return null;
        }

        List<TestingFlinkKubeClient.MockKubernetesWatch> getPodsWatches() {
            return podsWatches;
        }

        List<TestingFlinkKubeClient.MockKubernetesPodSharedInformer> getPodInformers() {
            return podInformers;
        }

        CompletableFuture<String> getStopPodFuture() {
            return stopPodFuture;
        }

        CompletableFuture<WatchCallbackHandler<KubernetesPod>>
                getSetWatchPodsAndDoCallbackFuture() {
            return setWatchPodsAndDoCallbackFuture;
        }

        @Override
        protected void prepareRunTest() {
            flinkConfig.setString(KubernetesConfigOptions.CLUSTER_ID, CLUSTER_ID);
            flinkConfig.setString(
                    TaskManagerOptions.RPC_PORT, String.valueOf(Constants.TASK_MANAGER_RPC_PORT));
            flinkConfig.set(TaskManagerOptions.TOTAL_PROCESS_MEMORY, MemorySize.ofMebiBytes(4096));
            // Default to WATCH mode for existing tests; INFORMER tests override this.
            flinkConfig.set(
                    KubernetesConfigOptions.POD_WATCHER_TYPE,
                    KubernetesConfigOptions.PodWatcherType.WATCH);

            flinkKubeClient = flinkKubeClientBuilder.build();
        }

        @Override
        protected void preparePreviousAttemptWorkers() {
            flinkKubeClientBuilder.setGetPodsWithLabelsFunction(
                    (ignore) -> Collections.singletonList(previousAttemptPod));
        }

        @Override
        protected ResourceManagerDriver<KubernetesWorkerNode> createResourceManagerDriver() {
            return new KubernetesResourceManagerDriver(
                    flinkConfig, flinkKubeClient, KUBERNETES_RESOURCE_MANAGER_CONFIGURATION);
        }

        @Override
        protected void validateInitialization() throws Exception {
            assertThat(getPodCallbackHandler()).isNotNull();
        }

        @Override
        protected void validateWorkersRecoveredFromPreviousAttempt(
                Collection<KubernetesWorkerNode> workers) {
            assertThat(workers).hasSize(1);

            final ResourceID resourceId = workers.iterator().next().getResourceID();
            assertThat(resourceId).asString().isEqualTo(previousAttemptPod.getName());
        }

        @Override
        protected void validateTermination() throws Exception {
            closeKubernetesWatchFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
        }

        @Override
        protected void validateDeregisterApplication() throws Exception {
            assertThat(stopAndCleanupClusterFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS))
                    .isEqualTo(CLUSTER_ID);
        }

        @Override
        protected void validateRequestedResources(
                Collection<TaskExecutorProcessSpec> taskExecutorProcessSpecs) throws Exception {
            assertThat(taskExecutorProcessSpecs).hasSize(1);

            final TaskExecutorProcessSpec taskExecutorProcessSpec =
                    taskExecutorProcessSpecs.iterator().next();
            final KubernetesPod pod = createTaskManagerPodFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
            final ResourceRequirements resourceRequirements =
                    pod.getInternalResource().getSpec().getContainers().get(0).getResources();

            assertThat(
                            resourceRequirements
                                    .getRequests()
                                    .get(Constants.RESOURCE_NAME_MEMORY)
                                    .getAmount())
                    .isEqualTo(
                            String.valueOf(
                                    taskExecutorProcessSpec
                                            .getTotalProcessMemorySize()
                                            .getMebiBytes()));
            assertThat(
                            resourceRequirements
                                    .getRequests()
                                    .get(Constants.RESOURCE_NAME_CPU)
                                    .getAmount())
                    .isEqualTo(
                            String.valueOf(
                                    taskExecutorProcessSpec
                                            .getCpuCores()
                                            .getValue()
                                            .doubleValue()));

            assertThat(
                            resourceRequirements
                                    .getLimits()
                                    .get(Constants.RESOURCE_NAME_MEMORY)
                                    .getAmount())
                    .isEqualTo(
                            String.valueOf(
                                    taskExecutorProcessSpec
                                            .getTotalProcessMemorySize()
                                            .getMebiBytes()));
            assertThat(
                            resourceRequirements
                                    .getLimits()
                                    .get(Constants.RESOURCE_NAME_CPU)
                                    .getAmount())
                    .isEqualTo(
                            String.valueOf(
                                    taskExecutorProcessSpec
                                            .getCpuCores()
                                            .getValue()
                                            .doubleValue()));
        }

        @Override
        protected void validateReleaseResources(Collection<KubernetesWorkerNode> workerNodes)
                throws Exception {
            assertThat(workerNodes).hasSize(1);

            final ResourceID resourceId = workerNodes.iterator().next().getResourceID();
            assertThat(stopPodFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS))
                    .isEqualTo(resourceId.toString());
        }

        void testOnPodTerminated(Consumer<List<KubernetesPod>> sendPodTerminatedEvent)
                throws Exception {
            testOnPodTerminated(sendPodTerminatedEvent, true, true);
        }

        void testOnPodTerminated(
                Consumer<List<KubernetesPod>> sendPodTerminatedEvent,
                boolean isPodScheduled,
                boolean isPodTerminated)
                throws Exception {
            final CompletableFuture<KubernetesWorkerNode> requestResourceFuture =
                    new CompletableFuture<>();
            final CompletableFuture<ResourceID> onWorkerTerminatedConsumer =
                    new CompletableFuture<>();

            resourceEventHandlerBuilder.setOnWorkerTerminatedConsumer(
                    (resourceId, ignore) -> onWorkerTerminatedConsumer.complete(resourceId));

            runTest(
                    () -> {
                        // request new pod and send onAdded event
                        runInMainThread(
                                () ->
                                        getDriver()
                                                .requestResource(TASK_EXECUTOR_PROCESS_SPEC)
                                                .thenAccept(requestResourceFuture::complete));
                        final KubernetesPod pod =
                                createTaskManagerPodFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);

                        // prepare validation
                        // - pod removed
                        // - onTerminated is called in main thread with correct resource id
                        final CompletableFuture<Void> validationFuture =
                                CompletableFuture.allOf(
                                        stopPodFuture.thenAccept(
                                                (podname) ->
                                                        assertThat(podname)
                                                                .isEqualTo(pod.getName())),
                                        onWorkerTerminatedConsumer.thenAccept(
                                                (resourceId) -> {
                                                    validateInMainThread();
                                                    assertThat(resourceId)
                                                            .asString()
                                                            .isEqualTo(pod.getName());
                                                }));

                        sendPodTerminatedEvent.accept(
                                Collections.singletonList(
                                        new TestingKubernetesPod(
                                                pod.getName(), isPodScheduled, isPodTerminated)));

                        // make sure finishing validation
                        validationFuture.get(TIMEOUT_SEC, TimeUnit.SECONDS);
                    });
        }
    }
}
