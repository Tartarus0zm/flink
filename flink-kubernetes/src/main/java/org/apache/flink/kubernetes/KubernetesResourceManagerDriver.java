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

import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.BlobServerOptions;
import org.apache.flink.configuration.ConfigConstants;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.ResourceManagerOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.configuration.KubernetesResourceManagerDriverConfiguration;
import org.apache.flink.kubernetes.kubeclient.FlinkKubeClient;
import org.apache.flink.kubernetes.kubeclient.FlinkPod;
import org.apache.flink.kubernetes.kubeclient.decorators.ExternalServiceDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.IngressDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.InternalServiceDecorator;
import org.apache.flink.kubernetes.kubeclient.factory.KubernetesTaskManagerFactory;
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesTaskGroupParameters;
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesTaskManagerParameters;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesJobSchedulePolicy;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesPod;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesPodSharedInformer;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesTaskGroup;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesTooOldResourceVersionException;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesWatch;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.kubernetes.utils.KubernetesUtils;
import org.apache.flink.runtime.clusterframework.ApplicationStatus;
import org.apache.flink.runtime.clusterframework.BootstrapTools;
import org.apache.flink.runtime.clusterframework.ContaineredTaskManagerParameters;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessSpec;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessUtils;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.externalresource.ExternalResourceUtils;
import org.apache.flink.runtime.jobmanager.HighAvailabilityMode;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.active.AbstractResourceManagerDriver;
import org.apache.flink.runtime.resourcemanager.active.ResourceManagerDriver;
import org.apache.flink.runtime.resourcemanager.exceptions.ResourceManagerException;
import org.apache.flink.runtime.util.ResourceManagerUtils;
import org.apache.flink.runtime.util.config.memory.ProcessMemoryUtils;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.FileUtils;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;
import org.apache.flink.util.concurrent.FutureUtils;

import com.kuaishou.dataarch.kawi.client.JobSchedulePolicyOperation;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.client.KubernetesClientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import vo.io.kwai.batch.v1alpha1.TaskGroup;
import vo.io.kwai.batch.v1alpha1.TaskGroupSpec;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.utils.Constants.ENV_FLINK_POD_IP_ADDRESS;
import static org.apache.flink.kubernetes.utils.Constants.ENV_FLINK_POD_NAME;
import static org.apache.flink.kubernetes.utils.Constants.LABEL_COMPONENT_AM_IP;
import static org.apache.flink.kubernetes.utils.Constants.LABEL_COMPONENT_AM_POD_NAME;
import static org.apache.flink.kubernetes.utils.Constants.LABEL_COMPONENT_AM_PORT;
import static org.apache.flink.kubernetes.utils.Constants.TASK_GROUP_POD_NAME;

/** Implementation of {@link ResourceManagerDriver} for Kubernetes deployment. */
public class KubernetesResourceManagerDriver
        extends AbstractResourceManagerDriver<KubernetesWorkerNode> {

    private static final Logger LOG =
            LoggerFactory.getLogger(KubernetesResourceManagerDriver.class);

    private static final String AM_POD_NAME = System.getenv(ENV_FLINK_POD_NAME);

    private static final String AM_POD_IP = System.getenv(ENV_FLINK_POD_IP_ADDRESS);

    /** The taskmanager pod name pattern is {clusterId}-{taskmanager}-{attemptId}-{podIndex}. */
    private static final String TASK_MANAGER_POD_FORMAT = "%s-taskmanager-%d-%d";

    private static final String TASK_GROUP_NAME_FORMAT = "%s-taskmanager-%d";

    private final String clusterId;

    private final String webInterfaceUrl;

    private final FlinkKubeClient flinkKubeClient;

    /** Request resource futures, keyed by pod names. */
    private final Map<String, CompletableFuture<KubernetesWorkerNode>> requestResourceFutures;

    /** When ResourceManager failover, the max attempt should recover. */
    private long currentMaxAttemptId = 0;

    /** Current max pod index. When creating a new pod, it should increase one. */
    private long currentMaxPodId = 0;

    private Optional<KubernetesWatch> podsWatchOpt = Optional.empty();

    @Nullable private KubernetesPodSharedInformer podInformer;

    private final KubernetesConfigOptions.PodWatcherType podWatcherType;

    private volatile boolean running;

    private FlinkPod taskManagerPodTemplate;

    private long currentMaxTaskGroupId = 0;

    private final Map<TaskExecutorProcessSpec, KubernetesTaskGroup> taskGroups;

    private final List<Long> activePods;

    private final List<Long> podsToReconcile;

    private final Time taskGroupConciliationInterval;

    private final boolean isTaskGroupMode;

    private boolean taskGroupUpdateTaskScheduled;

    private final TaskExecutorProcessSpec taskExecutorProcessSpec;

    @Nullable private ScheduledFuture<?> taskGroupReconcileCheck;

    /**
     * The expected worker count notified by the Scheduler. -1 means not yet received. Updated on
     * parallelism init, Adaptive Rescale, and hot-update.
     *
     * <p>NOTE: Only meaningful in single-job (Application Mode) TaskGroup deployments.
     */
    private int pendingExpectedWorkerCount = -1;

    /**
     * The last expected-replicas value that was SUCCESSFULLY written to the K8s TaskGroup. -1 means
     * never written. Updated only in the K8s write success callback (not optimistically).
     */
    private int lastPatchedExpectedReplicas = -1;

    /** Retry count for the current patch-annotation operation. Reset on success or giving up. */
    private int patchAnnotationRetryCount = 0;

    /**
     * Maximum retry count for patch-annotation operations, read from configuration {@link
     * ResourceManagerOptions#TASK_GROUP_ANNOTATION_PATCH_MAX_RETRIES}.
     */
    private final int patchAnnotationMaxRetries;

    public KubernetesResourceManagerDriver(
            Configuration flinkConfig,
            FlinkKubeClient flinkKubeClient,
            KubernetesResourceManagerDriverConfiguration configuration) {
        super(flinkConfig, GlobalConfiguration.loadConfiguration());
        this.clusterId = Preconditions.checkNotNull(configuration.getClusterId());
        this.webInterfaceUrl = configuration.getWebInterfaceUrl();
        this.flinkKubeClient = Preconditions.checkNotNull(flinkKubeClient);
        this.requestResourceFutures = new HashMap<>();
        this.isTaskGroupMode =
                flinkConfig
                        .get(KubernetesConfigOptions.JOB_MANAGER_COMPONENT_TYPE)
                        .equals(KubernetesConfigOptions.JobManagerComponentType.UnitedJob);
        this.taskGroups = new HashMap<>();
        this.activePods = new ArrayList<>();
        this.podsToReconcile = new ArrayList<>();
        this.taskGroupUpdateTaskScheduled = false;
        this.taskGroupConciliationInterval =
                Time.milliseconds(
                        flinkConfig
                                .get(ResourceManagerOptions.TASK_GROUP_RECONCILE_PERIOD)
                                .toMillis());
        this.patchAnnotationMaxRetries =
                flinkConfig.get(ResourceManagerOptions.TASK_GROUP_ANNOTATION_PATCH_MAX_RETRIES);
        this.podWatcherType = flinkConfig.get(KubernetesConfigOptions.POD_WATCHER_TYPE);
        this.taskExecutorProcessSpec =
                createDefaultTaskExecutorProcessSpec(configuration.getDefaultWorkerResourceSpec());
        this.running = false;
    }

    private TaskExecutorProcessSpec createDefaultTaskExecutorProcessSpec(
            WorkerResourceSpec defaultWorkerResourceSpec) {
        return TaskExecutorProcessUtils.processSpecFromWorkerResourceSpec(
                flinkConfig, defaultWorkerResourceSpec);
    }

    // ------------------------------------------------------------------------
    //  ResourceManagerDriver
    // ------------------------------------------------------------------------

    @Override
    protected void initializeInternal() throws Exception {
        final Map<String, String> labels = KubernetesUtils.getTaskManagerSelectors(clusterId);
        final PodCallbackHandlerImpl callbackHandler = new PodCallbackHandlerImpl();

        if (podWatcherType == KubernetesConfigOptions.PodWatcherType.INFORMER) {
            log.info("Using SharedIndexInformer for pod watching.");
            podInformer = flinkKubeClient.watchPodsWithInformer(labels, callbackHandler);
        } else {
            log.info("Using legacy Watch API for pod watching.");
            podsWatchOpt =
                    Optional.of(flinkKubeClient.watchPodsAndDoCallback(labels, callbackHandler));
        }
        final File podTemplateFile = KubernetesUtils.getTaskManagerPodTemplateFileInPod();
        if (podTemplateFile.exists()) {
            taskManagerPodTemplate =
                    KubernetesUtils.loadPodFromTemplateFile(
                            flinkKubeClient, podTemplateFile, Constants.MAIN_CONTAINER_NAME);
        } else {
            taskManagerPodTemplate = new FlinkPod.Builder().build();
        }

        updateKubernetesServiceTargetPortIfNecessary();
        updateUnitedJobLabelForExposeRestService();
        recoverTaskGroupsFromPreviousAttempts();
        recoverWorkerNodesFromPreviousAttempts();
        persistRestPortOnDisk();
        this.running = true;
    }

    /**
     * Persist rest port to local for other application can get it.
     *
     * @throws IOException \
     */
    private void persistRestPortOnDisk() throws IOException {
        final String localDirs = System.getenv(ConfigConstants.ENV_LOCAL_DIRS);
        if (StringUtils.isNullOrWhitespaceOnly(localDirs)) {
            LOG.warn("Kubernetes local directory is empty. Skipping persist.");
            return;
        }

        int restPort = flinkConfig.getInteger(RestOptions.PORT);
        File restPortFile = new File(localDirs + File.separator + Constants.REST_PORT_LOCAL_FILE);

        if (restPortFile.exists()) {
            restPortFile.delete();
        }
        restPortFile.createNewFile();
        FileUtils.writeFileUtf8(restPortFile, Integer.toString(restPort));
    }

    private void updateUnitedJobLabelForExposeRestService() {
        Map<String, String> labels = new HashMap<>();
        int restPort = ResourceManagerUtils.parseRestBindPortFromWebInterfaceUrl(webInterfaceUrl);
        flinkConfig.setInteger(RestOptions.PORT, restPort);
        labels.put(LABEL_COMPONENT_AM_POD_NAME, AM_POD_NAME);
        labels.put(LABEL_COMPONENT_AM_IP, AM_POD_IP);
        labels.put(LABEL_COMPONENT_AM_PORT, String.valueOf(restPort));

        LOG.info("Update united-job {} labels {}", clusterId, labels);
        flinkKubeClient
                .addLabelsToUnitedJob(labels)
                .handle(
                        (ignore, exception) -> {
                            if (exception != null) {
                                throw new RuntimeException(
                                        String.format(
                                                "Found exception when add label am ip/port/pod-name to UnitedJob labels, appId %s, pod-name %s, ip %s, rest-port %s",
                                                clusterId, AM_POD_NAME, AM_POD_IP, restPort),
                                        exception);
                            }
                            return null;
                        });
    }

    public void reconcileTaskGroupResource() {
        LOG.info("Reconciling task group resource.");
        KubernetesTaskGroup taskGroup =
                Preconditions.checkNotNull(
                        taskGroups.computeIfPresent(
                                taskExecutorProcessSpec,
                                (key, oldValue) -> {
                                    Optional<KubernetesTaskGroup> kubernetesTaskGroup =
                                            flinkKubeClient.getTaskGroup(oldValue.getName());
                                    return kubernetesTaskGroup.orElse(oldValue);
                                }));

        podsToReconcile.removeIf(
                index -> {
                    CompletableFuture<KubernetesWorkerNode> future =
                            requestResourceFutures.get(taskGroup.getName() + "-" + index);
                    if (future != null && future.isCancelled()) {
                        log.info(
                                "Pod {} is cancelled before create task-group, just remove it from indexes.",
                                taskGroup.getName() + "-" + index);
                        activePods.remove(index);
                        return true;
                    }
                    return false;
                });

        taskGroup.setIndexNumbers(generateCurrentTaskGroupIndices());

        log.info(
                "Submitting TaskGroup with name {} and request numbers {} new maxPodId {}, number of pending pod requests {}.",
                taskGroup.getName(),
                podsToReconcile.size(),
                currentMaxPodId - 1,
                requestResourceFutures.size());
        final List<Long> diffPods = new ArrayList<>(podsToReconcile);

        // For the patch branch (taskGroup already exists on the server), build a minimal patch
        // object that carries only metadata.name and spec.indexNumbers so we don't accidentally
        // overwrite other server-side fields such as spec.template.
        final KubernetesTaskGroup taskGroupToSubmit;
        if (taskGroup.isFromServer()) {
            TaskGroup patchResource = new TaskGroup();
            patchResource.setMetadata(
                    new ObjectMetaBuilder().withName(taskGroup.getName()).build());
            TaskGroupSpec patchSpec = new TaskGroupSpec();
            patchSpec.setIndexNumbers(taskGroup.getIndexNumbers());
            patchResource.setSpec(patchSpec);
            taskGroupToSubmit = new KubernetesTaskGroup(patchResource, true);
        } else {
            taskGroupToSubmit = taskGroup;
        }

        final CompletableFuture<Void> createTaskGroupFuture =
                flinkKubeClient.createOrPatchTaskGroup(taskGroupToSubmit);

        FutureUtils.assertNoException(
                createTaskGroupFuture.handleAsync(
                        (ignore, exception) -> {
                            if (exception != null) {
                                log.warn(
                                        "Could not create task-group {}, exception: {}",
                                        taskGroup.getName(),
                                        exception);
                                diffPods.forEach(
                                        index -> {
                                            CompletableFuture<KubernetesWorkerNode> future =
                                                    requestResourceFutures.remove(
                                                            taskGroup.getName() + "-" + index);
                                            if (future != null) {
                                                future.completeExceptionally(exception);
                                            }
                                        });
                                diffPods.forEach(activePods::remove);
                                podsToReconcile.clear();
                            } else {
                                diffPods.forEach(
                                        index -> {
                                            CompletableFuture<KubernetesWorkerNode> future =
                                                    requestResourceFutures.get(
                                                            taskGroup.getName() + "-" + index);
                                            if (future != null && future.isCancelled()) {
                                                stopPod(taskGroup.getName() + "-" + index);
                                                log.info(
                                                        "Pod {} is cancelled before create pod finish, stop it.",
                                                        taskGroup.getName() + "-" + index);
                                            } else {
                                                log.info(
                                                        "Pod {} is created.",
                                                        taskGroup.getName() + "-" + index);
                                            }
                                        });
                                // For CREATE (not fromServer): update lastPatchedExpectedReplicas
                                // if expected-replicas annotation was injected at creation time.
                                // Use taskGroupToSubmit.isFromServer() rather than
                                // taskGroup.isFromServer() because taskGroup may have been
                                // refreshed from the server (isFromServer=true) between the time
                                // the reconcile was scheduled and when the callback fires.
                                if (!taskGroupToSubmit.isFromServer()
                                        && pendingExpectedWorkerCount >= 0) {
                                    lastPatchedExpectedReplicas = pendingExpectedWorkerCount;
                                    log.info(
                                            "TaskGroup {} created with expected-replicas={}.",
                                            taskGroup.getName(),
                                            lastPatchedExpectedReplicas);
                                }
                            }
                            return null;
                        },
                        getMainThreadExecutor()));

        diffPods.forEach(
                index -> {
                    CompletableFuture<KubernetesWorkerNode> future =
                            requestResourceFutures.get(taskGroup.getName() + "-" + index);
                    FutureUtils.assertNoException(
                            future.handle(
                                    (ignore, t) -> {
                                        if (t == null) {
                                            return null;
                                        }
                                        // Unwrap CompletionException cause if any
                                        if (t instanceof CompletionException
                                                && t.getCause() != null) {
                                            t = t.getCause();
                                        }
                                        if (t instanceof CancellationException) {

                                            requestResourceFutures.remove(
                                                    taskGroup.getName() + "-" + index);
                                            if (createTaskGroupFuture.isDone()) {
                                                log.info(
                                                        "pod {} is cancelled before scheduled, stop it.",
                                                        taskGroup.getName() + "-" + index);
                                                stopPod(taskGroup.getName() + "-" + index);
                                            }
                                        } else if (t instanceof RetryableException
                                                || t instanceof KubernetesClientException) {
                                            // ignore transient / retriable errors
                                        } else {
                                            log.error("Error completing resource request.", t);
                                            ExceptionUtils.rethrow(t);
                                        }
                                        return null;
                                    }));
                });
        podsToReconcile.clear();
        taskGroupUpdateTaskScheduled = false;
    }

    @Override
    public void terminate() throws Exception {
        if (!running) {
            return;
        }
        running = false;

        // shut down all components
        Exception exception = null;

        try {
            podsWatchOpt.ifPresent(KubernetesWatch::close);
            if (podInformer != null) {
                podInformer.close();
            }
        } catch (Exception e) {
            exception = e;
        }

        if (taskGroupReconcileCheck != null) {
            taskGroupReconcileCheck.cancel(false);
            taskGroupReconcileCheck = null;
        }

        try {
            flinkKubeClient.close();
            deleteRestPortOnDisk();
        } catch (Exception e) {
            exception = ExceptionUtils.firstOrSuppressed(e, exception);
        }

        if (exception != null) {
            throw exception;
        }
    }

    private void deleteRestPortOnDisk() {
        final String localDirs = System.getenv(ConfigConstants.ENV_LOCAL_DIRS);
        if (StringUtils.isNullOrWhitespaceOnly(localDirs)) {
            LOG.warn("Kubernetes local directory is empty. Skipping delete rest port.");
            return;
        }

        File restPortFile = new File(localDirs + File.separator + Constants.REST_PORT_LOCAL_FILE);
        if (restPortFile.exists()) {
            LOG.info(
                    "Deleting rest port file {} when stopping kubernetes resource manager driver",
                    restPortFile.getAbsolutePath());
            restPortFile.delete();
        }
    }

    @Override
    public void deregisterApplication(
            ApplicationStatus finalStatus, @Nullable String optionalDiagnostics) {
        log.info(
                "Deregistering Flink Kubernetes cluster, clusterId: {}, diagnostics: {}, finalStatus: {}, isTaskGroup: {}",
                clusterId,
                optionalDiagnostics == null ? "" : optionalDiagnostics,
                finalStatus.getUnitedJobState(),
                isTaskGroupMode);

        String unitedJobState = finalStatus.getUnitedJobState();
        if (!isTaskGroupMode
                || unitedJobState.equals(ApplicationStatus.UNKNOWN.getUnitedJobState())) {
            flinkKubeClient.stopAndCleanupCluster(clusterId);
        } else {
            flinkKubeClient.deregisterUnitedJob(clusterId, unitedJobState, optionalDiagnostics);
        }
    }

    @Override
    public CompletableFuture<KubernetesWorkerNode> requestResource(
            TaskExecutorProcessSpec taskExecutorProcessSpec) {
        Preconditions.checkArgument(
                Objects.equals(this.taskExecutorProcessSpec, taskExecutorProcessSpec));
        updateBlockedNodes();

        if (isTaskGroupMode) {
            return allocateResourcesWithTaskGroup();
        }
        final KubernetesTaskManagerParameters parameters =
                createKubernetesTaskManagerParameters(taskExecutorProcessSpec);
        final KubernetesPod taskManagerPod =
                KubernetesTaskManagerFactory.buildTaskManagerKubernetesPod(
                        taskManagerPodTemplate, parameters);
        final String podName = taskManagerPod.getName();
        final CompletableFuture<KubernetesWorkerNode> requestResourceFuture =
                new CompletableFuture<>();

        requestResourceFutures.put(podName, requestResourceFuture);

        log.info(
                "Creating new TaskManager pod with name {} and resource <{},{}>.",
                podName,
                parameters.getTaskManagerMemoryMB(),
                parameters.getTaskManagerCPU());

        final CompletableFuture<Void> createPodFuture =
                flinkKubeClient.createTaskManagerPod(taskManagerPod);

        FutureUtils.assertNoException(
                createPodFuture.handleAsync(
                        (ignore, exception) -> {
                            if (exception != null) {
                                log.warn(
                                        "Could not create pod {}, exception: {}",
                                        podName,
                                        exception);
                                CompletableFuture<KubernetesWorkerNode> future =
                                        requestResourceFutures.remove(taskManagerPod.getName());
                                if (future != null) {
                                    future.completeExceptionally(exception);
                                }
                            } else {
                                if (requestResourceFuture.isCancelled()) {
                                    stopPod(podName);
                                    log.info(
                                            "pod {} is cancelled before create pod finish, stop it.",
                                            podName);
                                } else {
                                    log.info("Pod {} is created.", podName);
                                }
                            }
                            return null;
                        },
                        getMainThreadExecutor()));

        FutureUtils.assertNoException(
                requestResourceFuture.handle(
                        (ignore, t) -> {
                            if (t == null) {
                                return null;
                            }
                            // Unwrap CompletionException cause if any
                            if (t instanceof CompletionException && t.getCause() != null) {
                                t = t.getCause();
                            }
                            if (t instanceof CancellationException) {

                                requestResourceFutures.remove(taskManagerPod.getName());
                                if (createPodFuture.isDone()) {
                                    log.info(
                                            "pod {} is cancelled before scheduled, stop it.",
                                            podName);
                                    stopPod(taskManagerPod.getName());
                                }
                            } else if (t instanceof RetryableException
                                    || t instanceof KubernetesClientException) {
                                // ignore transient / retriable errors
                            } else {
                                log.error("Error completing resource request.", t);
                                ExceptionUtils.rethrow(t);
                            }
                            return null;
                        }));

        return requestResourceFuture;
    }

    public CompletableFuture<KubernetesWorkerNode> allocateResourcesWithTaskGroup() {
        Preconditions.checkState(
                isTaskGroupMode,
                "The kubernetes resource manager not support united-job, "
                        + "please ensure the k8s cluster supported it and check the params kubernetes.jobmanager.component-type be set to UnitedJob");

        // Create TaskGroup if not present
        KubernetesTaskGroup taskGroup =
                taskGroups.computeIfAbsent(
                        taskExecutorProcessSpec,
                        ignore -> {
                            final String taskGroupName =
                                    String.format(
                                            TASK_GROUP_NAME_FORMAT,
                                            clusterId,
                                            currentMaxTaskGroupId++);
                            log.info(
                                    "Creating new TaskGroup with name {} and resource <{},{}>.",
                                    taskGroupName,
                                    taskExecutorProcessSpec.getTotalProcessMemorySize(),
                                    taskExecutorProcessSpec.getCpuCores());
                            final KubernetesTaskGroupParameters kubernetesTaskGroupParameters =
                                    new KubernetesTaskGroupParameters(
                                            flinkConfig,
                                            taskGroupName,
                                            new ArrayList<>(),
                                            createKubernetesTaskManagerParameters(
                                                    taskExecutorProcessSpec));
                            KubernetesTaskGroup newTaskGroup =
                                    KubernetesTaskManagerFactory.buildTaskGroup(
                                            taskManagerPodTemplate, kubernetesTaskGroupParameters);
                            // Inject expected-replicas annotation at creation time if already
                            // received. lastPatchedExpectedReplicas will be updated in the CREATE
                            // success callback of reconcileTaskGroupResource().
                            if (pendingExpectedWorkerCount >= 0) {
                                newTaskGroup.putAnnotation(
                                        Constants.ANNOTATION_EXPECTED_REPLICAS,
                                        String.valueOf(pendingExpectedWorkerCount));
                                log.info(
                                        "TaskGroup {} will be created with expected-replicas={}.",
                                        taskGroupName,
                                        pendingExpectedWorkerCount);
                            }
                            return newTaskGroup;
                        });

        Preconditions.checkState(
                taskGroups.size() == 1,
                "Currently the fine-grained resource management is not supported, "
                        + "and there should be one and only one task group in the cluster.");

        Long newPod = currentMaxPodId++;
        final CompletableFuture<KubernetesWorkerNode> requestResourceFuture =
                new CompletableFuture<>();

        requestResourceFutures.put(taskGroup.getName() + "-" + newPod, requestResourceFuture);
        activePods.add(newPod);
        podsToReconcile.add(newPod);

        delayReconcileTaskGroup();
        return requestResourceFuture;
    }

    private void delayReconcileTaskGroup() {
        if (!taskGroupUpdateTaskScheduled) {
            taskGroupUpdateTaskScheduled = true;
            this.taskGroupReconcileCheck =
                    getMainThreadExecutor()
                            .schedule(
                                    this::reconcileTaskGroupResource,
                                    taskGroupConciliationInterval.toMilliseconds(),
                                    TimeUnit.MILLISECONDS);
            log.info(
                    "Begin schedule task for reconciling TaskGroup, new maxPodId {}, number of pending pod requests {}.",
                    currentMaxPodId - 1,
                    requestResourceFutures.size());
        } else {
            log.info(
                    "Will update TaskGroup next reconciliation period new maxPodId {}, number of pending pod requests {}.",
                    currentMaxPodId - 1,
                    requestResourceFutures.size());
        }
    }

    @Override
    public boolean tryCompletePendingRequest(ResourceID resourceId, String nodeId) {
        final CompletableFuture<KubernetesWorkerNode> future =
                requestResourceFutures.remove(resourceId.toString());
        if (future == null) {
            return false;
        }
        log.info(
                "Inline-completing pending resource request for {} (nodeId={}) "
                        + "during TaskExecutor registration.",
                resourceId.getStringWithMetadata(),
                nodeId);
        future.complete(new KubernetesWorkerNode(resourceId, nodeId));
        return true;
    }

    @Override
    public void onExpectedWorkerCountUpdated(int expectedWorkerCount) {
        if (pendingExpectedWorkerCount == expectedWorkerCount) {
            log.debug("Expected worker count unchanged ({}), skip.", expectedWorkerCount);
            return;
        }
        log.info(
                "Expected worker count updated: {} -> {}.",
                pendingExpectedWorkerCount,
                expectedWorkerCount);
        pendingExpectedWorkerCount = expectedWorkerCount;
        // Reset retry counter so the new target value gets a fresh attempt budget.
        // NOTE: In theory, a rapid parallelism oscillation (e.g., A → B → A) can
        // schedule two updateTaskGroupExpectedReplicas() calls in flight.  The
        // `lastPatchedExpectedReplicas == pendingExpectedWorkerCount` guard inside
        // updateTaskGroupExpectedReplicas() short-circuits the second call harmlessly.
        patchAnnotationRetryCount = 0;
        updateTaskGroupExpectedReplicas();
    }

    /**
     * Patches the TaskGroup expected-replicas annotation independently from
     * reconcileTaskGroupResource(). Uses JSON Merge Patch with only metadata.name + annotations.
     *
     * <p>Called when TaskGroup already exists on server (isFromServer=true) and the expected count
     * has changed. Supports retry up to {@code patchAnnotationMaxRetries} times (configured via
     * {@link ResourceManagerOptions#TASK_GROUP_ANNOTATION_PATCH_MAX_RETRIES}).
     */
    private void updateTaskGroupExpectedReplicas() {
        if (!isTaskGroupMode || pendingExpectedWorkerCount < 0) {
            return;
        }
        KubernetesTaskGroup taskGroup = taskGroups.get(taskExecutorProcessSpec);
        if (taskGroup == null || !taskGroup.isFromServer()) {
            // TaskGroup not yet on server; annotation will be injected at creation time
            log.debug(
                    "TaskGroup not yet on server; expected-replicas will be set at creation time.");
            return;
        }
        if (lastPatchedExpectedReplicas == pendingExpectedWorkerCount) {
            log.debug("Expected replicas already at {}, skip patch.", lastPatchedExpectedReplicas);
            return;
        }

        final int expectedReplicas = pendingExpectedWorkerCount;
        final String taskGroupName = taskGroup.getName();

        // Build minimal patch object: only metadata.name + metadata.annotations
        // JSON Merge Patch semantics: other fields (spec.indexNumbers etc.) are untouched
        TaskGroup patchResource = new TaskGroup();
        patchResource.setMetadata(new ObjectMetaBuilder().withName(taskGroupName).build());
        KubernetesTaskGroup annotationPatch = new KubernetesTaskGroup(patchResource, true);
        annotationPatch.putAnnotation(
                Constants.ANNOTATION_EXPECTED_REPLICAS, String.valueOf(expectedReplicas));

        // patchAnnotationRetryCount is 0-based on the first attempt and was already incremented
        // before the log line on retries, so print (patchAnnotationRetryCount + 1) as the
        // human-friendly "current attempt number" out of (patchAnnotationMaxRetries + 1) total.
        log.info(
                "Patching TaskGroup {} expected-replicas: {} -> {} (attempt {}/{}).",
                taskGroupName,
                lastPatchedExpectedReplicas,
                expectedReplicas,
                patchAnnotationRetryCount + 1,
                patchAnnotationMaxRetries + 1);

        FutureUtils.assertNoException(
                flinkKubeClient
                        .createOrPatchTaskGroup(annotationPatch)
                        .handleAsync(
                                (ignore, exception) -> {
                                    if (exception == null) {
                                        // Must update in the success callback, not optimistically
                                        lastPatchedExpectedReplicas = expectedReplicas;
                                        patchAnnotationRetryCount = 0;
                                        log.info(
                                                "TaskGroup {} expected-replicas patched to {}.",
                                                taskGroupName,
                                                expectedReplicas);
                                    } else {
                                        patchAnnotationRetryCount++;
                                        if (patchAnnotationRetryCount
                                                <= patchAnnotationMaxRetries) {
                                            log.warn(
                                                    "Failed to patch expected-replicas for TaskGroup {} "
                                                            + "(attempt {}/{}), retrying in {} ms. Cause: {}",
                                                    taskGroupName,
                                                    patchAnnotationRetryCount,
                                                    patchAnnotationMaxRetries + 1,
                                                    taskGroupConciliationInterval.toMilliseconds(),
                                                    exception.getMessage());
                                            getMainThreadExecutor()
                                                    .schedule(
                                                            this::updateTaskGroupExpectedReplicas,
                                                            taskGroupConciliationInterval
                                                                    .toMilliseconds(),
                                                            TimeUnit.MILLISECONDS);
                                        } else {
                                            log.warn(
                                                    "Failed to patch expected-replicas for TaskGroup {} after "
                                                            + "{} attempts, giving up. Will retry on next parallelism "
                                                            + "change. Cause: {}",
                                                    taskGroupName,
                                                    patchAnnotationMaxRetries + 1,
                                                    exception.getMessage());
                                            patchAnnotationRetryCount = 0;
                                        }
                                    }
                                    return null;
                                },
                                getMainThreadExecutor()));
    }

    private void updateBlockedNodes() {
        try {
            Optional<KubernetesJobSchedulePolicy> optionalKubernetesJobSchedulePolicy =
                    flinkKubeClient.getJobSchedulePolicy(clusterId);
            if (!optionalKubernetesJobSchedulePolicy.isPresent()) {
                log.error("Kubernetes job schedule policy {} not found.", clusterId);
                return;
            }

            KubernetesJobSchedulePolicy currentPolicy = optionalKubernetesJobSchedulePolicy.get();
            Set<String> newExcludeNodes = getBlockedNodeRetriever().getAllBlockedNodeIds();

            if (!currentPolicy.getExcludeNodes().equals(newExcludeNodes)) {
                // Build a minimal patch object with only the fields we intend to update.
                // The method's responsibility is to patch the resource with whatever is
                // provided; constructing the right patch shape is the caller's concern.
                KubernetesJobSchedulePolicy patchPolicy =
                        new KubernetesJobSchedulePolicy(
                                JobSchedulePolicyOperation.createJobSchedulePolicy(clusterId));
                patchPolicy.setExcludeNodes(newExcludeNodes);
                log.info(
                        "Update exclude nodes for job-schedule-policy {} to {}",
                        clusterId,
                        newExcludeNodes);
                flinkKubeClient.updateJobSchedulePolicy(patchPolicy).get();
            }
        } catch (Exception e) {
            log.error("Failed to update exclude nodes for job-schedule-policy {}.", clusterId, e);
        }
    }

    @Override
    public void releaseResource(KubernetesWorkerNode worker) {
        final String podName = worker.getResourceID().toString();

        log.info("Stopping TaskManager pod {}.", podName);
        if (isTaskGroupMode) {
            try {
                activePods.remove(worker.getIndex());
                delayReconcileTaskGroup();
            } catch (ResourceManagerException e) {
                log.error("Failed to remove pod index {} from task group indexes.", podName, e);
            }
        }

        stopPod(podName);
    }

    // ------------------------------------------------------------------------
    //  Internal
    // ------------------------------------------------------------------------

    private List<String> generateCurrentTaskGroupIndices() {
        return activePods.stream().map(String::valueOf).collect(Collectors.toList());
    }

    private void recoverMaxPodId(List<String> indices) {
        if (CollectionUtil.isNullOrEmpty(indices)) {
            return;
        }

        indices.forEach(
                index -> {
                    if (index.contains("-")) {
                        String[] parts = index.split("-");
                        Preconditions.checkState(parts.length == 2);
                        currentMaxPodId = Math.max(currentMaxPodId, Long.parseLong(parts[1]) + 1);
                    } else {
                        currentMaxPodId = Math.max(currentMaxPodId, Long.parseLong(index) + 1);
                    }
                });
    }

    private void recoverWorkerNodesFromPreviousAttempts() throws ResourceManagerException {
        List<KubernetesPod> podList =
                flinkKubeClient.getPodsWithLabels(
                        KubernetesUtils.getTaskManagerSelectors(clusterId));
        final List<KubernetesWorkerNode> recoveredWorkers = new ArrayList<>();
        Preconditions.checkState(
                activePods.isEmpty(),
                "Active pods should be empty before recover pods from server.");

        for (KubernetesPod pod : podList) {
            final KubernetesWorkerNode worker =
                    new KubernetesWorkerNode(new ResourceID(pod.getName()), pod.getNodeId());
            final long attempt = worker.getAttempt();
            if (attempt > currentMaxAttemptId) {
                currentMaxAttemptId = attempt;
            }

            if (pod.isTerminated() || !pod.isScheduled()) {
                stopPod(pod.getName());
            } else {
                recoveredWorkers.add(worker);
                activePods.add(worker.getIndex());
            }
        }

        log.info(
                "Recovered {} pods from previous attempts, current attempt id is {}.",
                recoveredWorkers.size(),
                ++currentMaxAttemptId);

        getResourceEventHandler().onPreviousAttemptWorkersRecovered(recoveredWorkers);
    }

    private void recoverTaskGroupsFromPreviousAttempts() {
        if (!isTaskGroupMode) {
            return;
        }

        List<KubernetesTaskGroup> taskGroupsWithLabels =
                flinkKubeClient.getTaskGroupsWithLabels(
                        KubernetesUtils.getTaskManagerSelectors(clusterId));

        Preconditions.checkState(
                taskGroupsWithLabels.size() <= 1,
                "There are more than one task groups in the cluster.",
                taskGroupsWithLabels.toString());

        if (!taskGroupsWithLabels.isEmpty()) {
            KubernetesTaskGroup recovered = taskGroupsWithLabels.get(0);
            taskGroups.put(taskExecutorProcessSpec, recovered);
            recoverMaxPodId(recovered.getCreatedIndexNumbers());

            // Recover lastPatchedExpectedReplicas from server annotation to avoid unnecessary
            // patch after RM Failover
            String annotationValue =
                    recovered.getAnnotations().get(Constants.ANNOTATION_EXPECTED_REPLICAS);
            if (annotationValue != null) {
                try {
                    lastPatchedExpectedReplicas = Integer.parseInt(annotationValue);
                    log.info(
                            "Recovered lastPatchedExpectedReplicas={} from TaskGroup {} annotation.",
                            lastPatchedExpectedReplicas,
                            recovered.getName());
                } catch (NumberFormatException e) {
                    log.warn(
                            "Invalid expected-replicas annotation '{}' in TaskGroup {}, ignoring.",
                            annotationValue,
                            recovered.getName(),
                            e);
                }
            }

            if (log.isDebugEnabled()) {
                log.debug(
                        "Recovered max pod number {} from previous attempts task-group {}.",
                        currentMaxPodId,
                        KubernetesUtils.tryToGetPrettyPrintYaml(recovered.getInternalResource()));
            } else {
                log.info(
                        "Recovered max pod number {} from previous attempts task-group {}.",
                        currentMaxPodId,
                        recovered);
            }
        }
    }

    private void updateKubernetesServiceTargetPortIfNecessary() throws Exception {
        if (!KubernetesUtils.isHostNetwork(flinkConfig)) {
            return;
        }
        final int restPort =
                ResourceManagerUtils.parseRestBindPortFromWebInterfaceUrl(webInterfaceUrl);
        Preconditions.checkArgument(
                restPort > 0, "Failed to parse rest port from " + webInterfaceUrl);
        flinkConfig.setInteger(RestOptions.PORT, restPort);
        final String restServiceName = ExternalServiceDecorator.getExternalServiceName(clusterId);
        flinkKubeClient
                .updateServiceTargetPort(restServiceName, Constants.REST_PORT_NAME, restPort)
                .get();

        if (flinkConfig.getString(KubernetesConfigOptions.INGRESS_PATH_PREFIX) != null) {
            // update ingress service port
            flinkKubeClient
                    .updateIngressServicePort(IngressDecorator.getIngressName(clusterId), restPort)
                    .get();
        }

        if (!HighAvailabilityMode.isHighAvailabilityModeActivated(flinkConfig)) {
            final String internalServiceName =
                    InternalServiceDecorator.getInternalServiceName(clusterId);
            flinkKubeClient
                    .updateServiceTargetPort(
                            internalServiceName,
                            Constants.BLOB_SERVER_PORT_NAME,
                            Integer.parseInt(flinkConfig.getString(BlobServerOptions.PORT)))
                    .get();
            flinkKubeClient
                    .updateServiceTargetPort(
                            internalServiceName,
                            Constants.JOB_MANAGER_RPC_PORT_NAME,
                            flinkConfig.getInteger(JobManagerOptions.PORT))
                    .get();
        }
    }

    private KubernetesTaskManagerParameters createKubernetesTaskManagerParameters(
            TaskExecutorProcessSpec taskExecutorProcessSpec) {
        final String podName;
        if (isTaskGroupMode) {
            podName = TASK_GROUP_POD_NAME;
        } else {
            podName =
                    String.format(
                            TASK_MANAGER_POD_FORMAT,
                            clusterId,
                            currentMaxAttemptId,
                            ++currentMaxPodId);
        }

        final ContaineredTaskManagerParameters taskManagerParameters =
                ContaineredTaskManagerParameters.create(flinkConfig, taskExecutorProcessSpec);

        final Configuration taskManagerConfig = new Configuration(flinkConfig);
        taskManagerConfig.set(TaskManagerOptions.TASK_MANAGER_RESOURCE_ID, podName);

        final String dynamicProperties =
                BootstrapTools.getDynamicPropertiesAsString(flinkClientConfig, taskManagerConfig);
        final String jvmMemOpts =
                ProcessMemoryUtils.generateJvmParametersStr(taskExecutorProcessSpec);
        return new KubernetesTaskManagerParameters(
                flinkConfig,
                podName,
                dynamicProperties,
                jvmMemOpts,
                taskManagerParameters,
                ExternalResourceUtils.getExternalResourceConfigurationKeys(
                        flinkConfig,
                        KubernetesConfigOptions.EXTERNAL_RESOURCE_KUBERNETES_CONFIG_KEY_SUFFIX));
    }

    private void handlePodEventsInMainThread(List<KubernetesPod> pods, PodEvent podEvent) {
        getMainThreadExecutor()
                .execute(
                        () -> {
                            for (KubernetesPod pod : pods) {
                                // we should also handle the deleted event to avoid situations where
                                // the pod itself doesn't reflect the status correctly (i.e. pod
                                // removed during the pending phase).
                                if (podEvent == PodEvent.DELETED || pod.isTerminated()) {
                                    onPodTerminated(pod);
                                } else if (pod.isScheduled()) {
                                    onPodScheduled(pod);
                                }
                            }
                        });
    }

    private void onPodScheduled(KubernetesPod pod) {
        final String podName = pod.getName();
        final CompletableFuture<KubernetesWorkerNode> requestResourceFuture =
                requestResourceFutures.remove(podName);

        if (requestResourceFuture == null) {
            log.debug("Ignore TaskManager pod that is already added: {}", podName);
            return;
        }

        log.info("Received new TaskManager pod: {}", podName);
        requestResourceFuture.complete(
                new KubernetesWorkerNode(new ResourceID(podName), pod.getNodeId()));
    }

    private void onPodTerminated(KubernetesPod pod) {
        final String podName = pod.getName();
        log.debug("TaskManager pod {} is terminated.", podName);

        // this is a safe net, in case onModified/onDeleted/onError is
        // received before onAdded
        final CompletableFuture<KubernetesWorkerNode> requestResourceFuture =
                requestResourceFutures.remove(podName);
        if (requestResourceFuture != null) {
            log.warn("Pod {} is terminated before being scheduled.", podName);
            requestResourceFuture.completeExceptionally(
                    new RetryableException("Pod is terminated."));
        }

        getResourceEventHandler()
                .onWorkerTerminated(new ResourceID(podName), pod.getTerminatedDiagnostics());
        if (isTaskGroupMode) {
            try {
                activePods.remove(pod.getIndex());
                delayReconcileTaskGroup();
                log.debug("TaskManager pod {} is removed from task group.", podName);
            } catch (ResourceManagerException e) {
                log.error("Failed to remove pod index {} from task group indexes.", podName, e);
            }
        }
        stopPod(podName);
    }

    private void stopPod(String podName) {
        flinkKubeClient
                .stopPod(podName)
                .whenComplete(
                        (ignore, throwable) -> {
                            if (throwable != null) {
                                log.warn(
                                        "Could not remove TaskManager pod {}, exception: ",
                                        podName,
                                        throwable);
                            }
                        });
    }

    private Optional<KubernetesWatch> watchTaskManagerPods() throws Exception {
        return Optional.of(
                flinkKubeClient.watchPodsAndDoCallback(
                        KubernetesUtils.getTaskManagerSelectors(clusterId),
                        new PodCallbackHandlerImpl()));
    }

    // ------------------------------------------------------------------------
    //  FlinkKubeClient.WatchCallbackHandler
    // ------------------------------------------------------------------------

    private class PodCallbackHandlerImpl
            implements FlinkKubeClient.WatchCallbackHandler<KubernetesPod> {
        @Override
        public void onAdded(List<KubernetesPod> pods) {
            handlePodEventsInMainThread(pods, PodEvent.ADDED);
        }

        @Override
        public void onModified(List<KubernetesPod> pods) {
            handlePodEventsInMainThread(pods, PodEvent.MODIFIED);
        }

        @Override
        public void onDeleted(List<KubernetesPod> pods) {
            handlePodEventsInMainThread(pods, PodEvent.DELETED);
        }

        @Override
        public void onError(List<KubernetesPod> pods) {
            handlePodEventsInMainThread(pods, PodEvent.ERROR);
        }

        @Override
        public void handleError(Throwable throwable) {
            if (podWatcherType == KubernetesConfigOptions.PodWatcherType.INFORMER) {
                // Informer handles reconnection internally. This path should not be
                // triggered from KubernetesPodSharedInformer during normal operation.
                log.error("Unexpected error from pod informer.", throwable);
                getResourceEventHandler().onError(throwable);
            } else {
                // Legacy Watch mode: handle HTTP 410 GONE by recreating the watch.
                if (throwable instanceof KubernetesTooOldResourceVersionException) {
                    getMainThreadExecutor()
                            .execute(
                                    () -> {
                                        if (running) {
                                            podsWatchOpt.ifPresent(KubernetesWatch::close);
                                            log.info("Creating a new watch on TaskManager pods.");
                                            try {
                                                podsWatchOpt = watchTaskManagerPods();
                                            } catch (Exception e) {
                                                getResourceEventHandler().onError(e);
                                            }
                                        }
                                    });
                } else {
                    getResourceEventHandler().onError(throwable);
                }
            }
        }
    }

    private static class RetryableException extends FlinkException {
        private static final long serialVersionUID = 1L;

        RetryableException(String message) {
            super(message);
        }
    }

    /** Internal type of the pod event. */
    private enum PodEvent {
        ADDED,
        MODIFIED,
        DELETED,
        ERROR
    }
}
