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

package org.apache.flink.kubernetes.kubeclient;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.configuration.KubernetesLeaderElectionConfiguration;
import org.apache.flink.kubernetes.kubeclient.decorators.ExternalServiceDecorator;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesConfigMap;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesConfigMapSharedInformer;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesException;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesJobSchedulePolicy;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesLeaderElector;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesPod;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesPodSharedInformer;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesPodsWatcher;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesService;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesTaskGroup;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesWatch;
import org.apache.flink.kubernetes.kubeclient.services.ServiceType;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.kubernetes.utils.KubernetesUtils;
import org.apache.flink.runtime.persistence.PossibleInconsistentStateException;
import org.apache.flink.util.CollectionUtil;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.ExecutorUtils;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.StringUtils;
import org.apache.flink.util.concurrent.FutureUtils;

import org.apache.flink.shaded.gson.com.google.gson.Gson;

import io.fabric8.kubernetes.api.model.ConfigMap;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.ListOptionsBuilder;
import io.fabric8.kubernetes.api.model.OwnerReference;
import io.fabric8.kubernetes.api.model.OwnerReferenceBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.ServiceBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.networking.v1beta1.Ingress;
import io.fabric8.kubernetes.api.model.networking.v1beta1.IngressBuilder;
import io.fabric8.kubernetes.client.KubernetesClientException;
import io.fabric8.kubernetes.client.NamespacedKubernetesClient;
import io.fabric8.kubernetes.client.dsl.base.PatchContext;
import io.fabric8.kubernetes.client.dsl.base.PatchType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import vo.io.kwai.batch.v1alpha1.JobSchedulePolicy;
import vo.io.kwai.batch.v1alpha1.JobSchedulePolicyList;
import vo.io.kwai.batch.v1alpha1.TaskGroup;
import vo.io.kwai.batch.v1alpha1.TaskGroupList;
import vo.io.kwai.batch.v1alpha1.UnitedJob;

import java.io.File;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.utils.Constants.KUBERNETES_ZERO_RESOURCE_VERSION;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** The implementation of {@link FlinkKubeClient}. */
public class Fabric8FlinkKubeClient implements FlinkKubeClient {

    private static final Logger LOG = LoggerFactory.getLogger(Fabric8FlinkKubeClient.class);

    private final String clusterId;
    private final String namespace;
    private final int maxRetryAttempts;
    private final KubernetesConfigOptions.NodePortAddressType nodePortAddressType;

    private final NamespacedKubernetesClient internalClient;
    private final ExecutorService kubeClientExecutorService;
    private final boolean isTaskGroupMode;
    // save the master deployment atomic reference for setting owner reference of task manager pods
    private final AtomicReference<HasMetadata> masterResourceRef;
    private final Configuration flinkConfig;

    public Fabric8FlinkKubeClient(
            Configuration flinkConfig,
            NamespacedKubernetesClient client,
            ExecutorService executorService) {
        this.clusterId =
                flinkConfig
                        .getOptional(KubernetesConfigOptions.CLUSTER_ID)
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                String.format(
                                                        "Configuration option '%s' is not set.",
                                                        KubernetesConfigOptions.CLUSTER_ID.key())));
        this.namespace = flinkConfig.getString(KubernetesConfigOptions.NAMESPACE);
        this.maxRetryAttempts =
                flinkConfig.getInteger(
                        KubernetesConfigOptions.KUBERNETES_TRANSACTIONAL_OPERATION_MAX_RETRIES);
        this.nodePortAddressType =
                flinkConfig.get(
                        KubernetesConfigOptions.REST_SERVICE_EXPOSED_NODE_PORT_ADDRESS_TYPE);
        this.internalClient = checkNotNull(client);
        this.kubeClientExecutorService = checkNotNull(executorService);
        this.isTaskGroupMode =
                flinkConfig
                        .get(KubernetesConfigOptions.JOB_MANAGER_COMPONENT_TYPE)
                        .equals(KubernetesConfigOptions.JobManagerComponentType.UnitedJob);
        this.masterResourceRef = new AtomicReference<>();
        this.flinkConfig = flinkConfig;
    }

    public NamespacedKubernetesClient getInternalClient() {
        return internalClient;
    }

    @Override
    public <T extends HasMetadata> void createJobManagerComponent(
            FlinkJobManagerSpecification<T> kubernetesJMSpec) {
        final T jobManager = kubernetesJMSpec.getJobManager();
        final List<HasMetadata> accompanyingResources = kubernetesJMSpec.getAccompanyingResources();

        // create Deployment
        LOG.debug(
                "Start to create k8s resource with spec {}{}",
                System.lineSeparator(),
                KubernetesUtils.tryToGetPrettyPrintYaml(jobManager));
        T createdJobManager =
                internalClient
                        .resource(jobManager)
                        .createOr(
                                ignore -> {
                                    LOG.error(
                                            "Failed to create k8s jobmanager {}",
                                            jobManager.getMetadata().getName());
                                    return (T) getOrRequestMasterResource();
                                });
        masterResourceRef.compareAndSet(null, checkNotNull(createdJobManager));

        // Note that we should use the uid of the created Deployment for the OwnerReference.
        setOwnerReference(createdJobManager, accompanyingResources);

        accompanyingResources.forEach(
                accompanyingResource ->
                        this.internalClient
                                .resource(accompanyingResource)
                                .createOr(
                                        accompanyingResourcesOperation -> {
                                            LOG.warn(
                                                    "Failed to create accompanying resource {}, try to update it",
                                                    accompanyingResource.getKind()
                                                            + ": "
                                                            + accompanyingResource
                                                                    .getMetadata()
                                                                    .getName());
                                            return accompanyingResourcesOperation.update();
                                        }));
    }

    @Override
    public CompletableFuture<Void> createTaskManagerPod(KubernetesPod kubernetesPod) {
        return CompletableFuture.runAsync(
                () -> {
                    // Note that we should use the uid of the master Deployment for the
                    // OwnerReference.
                    setOwnerReference(
                            checkNotNull(getOrRequestMasterResource()),
                            Collections.singletonList(kubernetesPod.getInternalResource()));

                    LOG.debug(
                            "Start to create pod with spec {}{}",
                            System.lineSeparator(),
                            KubernetesUtils.tryToGetPrettyPrintYaml(
                                    kubernetesPod.getInternalResource()));

                    this.internalClient.resource(kubernetesPod.getInternalResource()).create();
                },
                kubeClientExecutorService);
    }

    public Optional<Deployment> getDeployment() {
        return Optional.ofNullable(
                this.internalClient
                        .apps()
                        .deployments()
                        .withName(KubernetesUtils.getDeploymentName(clusterId))
                        .get());
    }

    private HasMetadata getOrRequestMasterResource() {
        if (masterResourceRef.get() == null) {
            Optional<? extends HasMetadata> masterResource = getMasterResource();
            if (!masterResource.isPresent()) {
                throw new RuntimeException(
                        "Failed to find Deployment named "
                                + clusterId
                                + " in namespace "
                                + this.namespace);
            }
            masterResourceRef.compareAndSet(null, masterResource.get());
        }
        return masterResourceRef.get();
    }

    private Optional<? extends HasMetadata> getMasterResource() {
        return isTaskGroupMode ? getUnitedJob() : getDeployment();
    }

    @Override
    public CompletableFuture<Void> stopPod(String podName) {
        return CompletableFuture.runAsync(
                () -> this.internalClient.pods().withName(podName).delete(),
                kubeClientExecutorService);
    }

    @Override
    public Optional<Endpoint> getRestEndpoint(String clusterId) {
        if (isTaskGroupMode) {
            int restPort = this.flinkConfig.getInteger(RestOptions.PORT);
            Map<String, String> unitedJobLabels =
                    getOrRequestMasterResource().getMetadata().getLabels();
            String restAddress =
                    unitedJobLabels.getOrDefault(
                            Constants.LABEL_COMPONENT_AM_IP,
                            flinkConfig.getString(RestOptions.ADDRESS));
            restPort =
                    Integer.parseInt(
                            unitedJobLabels.getOrDefault(
                                    Constants.LABEL_COMPONENT_AM_PORT, String.valueOf(restPort)));
            if (StringUtils.isNullOrWhitespaceOnly(restAddress) || restPort <= 0) {
                return Optional.empty();
            }
            return Optional.of(new Endpoint(restAddress, restPort));
        }

        Optional<KubernetesService> restService =
                getService(ExternalServiceDecorator.getExternalServiceName(clusterId));
        if (!restService.isPresent()) {
            return Optional.empty();
        }

        final Service service = restService.get().getInternalResource();

        final KubernetesConfigOptions.ServiceExposedType serviceExposedType =
                ServiceType.classify(service);

        return serviceExposedType
                .serviceType()
                .getRestEndpoint(service, internalClient, nodePortAddressType);
    }

    @Override
    public List<KubernetesPod> getPodsWithLabels(Map<String, String> labels) {
        final List<Pod> podList =
                this.internalClient
                        .pods()
                        .withLabels(labels)
                        .list(
                                new ListOptionsBuilder()
                                        .withResourceVersion(KUBERNETES_ZERO_RESOURCE_VERSION)
                                        .build())
                        .getItems();

        if (podList == null || podList.isEmpty()) {
            return new ArrayList<>();
        }

        return podList.stream().map(KubernetesPod::new).collect(Collectors.toList());
    }

    @Override
    public void stopAndCleanupCluster(String clusterId) {
        if (isTaskGroupMode) {
            this.internalClient
                    .resources(UnitedJob.class)
                    .withName(KubernetesUtils.getDeploymentName(clusterId))
                    .cascading(true)
                    .delete();
        } else {
            this.internalClient
                    .apps()
                    .deployments()
                    .withName(KubernetesUtils.getDeploymentName(clusterId))
                    .cascading(true)
                    .delete();
        }
        LOG.info("Stopped and cleaned up cluster {}", clusterId);
    }

    @Override
    public Optional<KubernetesService> getService(String serviceName) {
        final Service service =
                this.internalClient
                        .services()
                        .inNamespace(this.namespace)
                        .withName(serviceName)
                        .get();
        if (service == null) {
            LOG.debug("Service {} does not exist", serviceName);
            return Optional.empty();
        }
        return Optional.of(new KubernetesService(service));
    }

    @Override
    public KubernetesWatch watchPodsAndDoCallback(
            Map<String, String> labels, WatchCallbackHandler<KubernetesPod> podCallbackHandler)
            throws Exception {
        return FutureUtils.retry(
                        () ->
                                CompletableFuture.supplyAsync(
                                        () ->
                                                new KubernetesWatch(
                                                        this.internalClient
                                                                .pods()
                                                                .withLabels(labels)
                                                                .withResourceVersion(
                                                                        KUBERNETES_ZERO_RESOURCE_VERSION)
                                                                .watch(
                                                                        new KubernetesPodsWatcher(
                                                                                podCallbackHandler))),
                                        kubeClientExecutorService),
                        maxRetryAttempts,
                        t ->
                                ExceptionUtils.findThrowable(t, KubernetesClientException.class)
                                        .isPresent(),
                        kubeClientExecutorService)
                .get();
    }

    @Override
    public KubernetesPodSharedInformer watchPodsWithInformer(
            Map<String, String> labels, WatchCallbackHandler<KubernetesPod> podCallbackHandler) {
        return new KubernetesPodSharedInformer(this.internalClient, labels, podCallbackHandler);
    }

    @Override
    public KubernetesLeaderElector createLeaderElector(
            KubernetesLeaderElectionConfiguration leaderElectionConfiguration,
            KubernetesLeaderElector.LeaderCallbackHandler leaderCallbackHandler) {
        return new KubernetesLeaderElector(
                this.internalClient, leaderElectionConfiguration, leaderCallbackHandler);
    }

    @Override
    public CompletableFuture<Void> createConfigMap(KubernetesConfigMap configMap) {
        final String configMapName = configMap.getName();
        return CompletableFuture.runAsync(
                        () ->
                                this.internalClient
                                        .configMaps()
                                        .create(configMap.getInternalResource()),
                        kubeClientExecutorService)
                .exceptionally(
                        throwable -> {
                            throw new CompletionException(
                                    new KubernetesException(
                                            "Failed to create ConfigMap " + configMapName,
                                            throwable));
                        });
    }

    @Override
    public Optional<KubernetesConfigMap> getConfigMap(String name) {
        final ConfigMap configMap = this.internalClient.configMaps().withName(name).get();
        return configMap == null
                ? Optional.empty()
                : Optional.of(new KubernetesConfigMap(configMap));
    }

    @Override
    public CompletableFuture<Boolean> checkAndUpdateConfigMap(
            String configMapName,
            Function<KubernetesConfigMap, Optional<KubernetesConfigMap>> updateFunction) {
        return FutureUtils.retry(
                () -> attemptCheckAndUpdateConfigMap(configMapName, updateFunction),
                maxRetryAttempts,
                // Only KubernetesClientException is retryable
                t -> ExceptionUtils.findThrowable(t, KubernetesClientException.class).isPresent(),
                kubeClientExecutorService);
    }

    private CompletableFuture<Boolean> attemptCheckAndUpdateConfigMap(
            String configMapName,
            Function<KubernetesConfigMap, Optional<KubernetesConfigMap>> updateFunction) {
        return CompletableFuture.supplyAsync(
                () -> {
                    final KubernetesConfigMap configMap =
                            getConfigMap(configMapName)
                                    .orElseThrow(
                                            () ->
                                                    new CompletionException(
                                                            new KubernetesException(
                                                                    "Cannot retry checkAndUpdateConfigMap with configMap "
                                                                            + configMapName
                                                                            + " because it does not exist.")));
                    final Optional<KubernetesConfigMap> maybeUpdate =
                            updateFunction.apply(configMap);
                    if (maybeUpdate.isPresent()) {
                        try {
                            internalClient
                                    .configMaps()
                                    .inNamespace(this.namespace)
                                    .withName(configMapName)
                                    .lockResourceVersion(maybeUpdate.get().getResourceVersion())
                                    .replace(maybeUpdate.get().getInternalResource());
                            return true;
                        } catch (Throwable throwable) {
                            LOG.debug(
                                    "Failed to update ConfigMap {} with data {}. Trying again.",
                                    configMap.getName(),
                                    configMap.getData());
                            // the client implementation does not expose the different kind of error
                            // causes to a degree that we could do a more fine-grained error
                            // handling here
                            throw new CompletionException(
                                    new PossibleInconsistentStateException(throwable));
                        }
                    }
                    return false;
                },
                kubeClientExecutorService);
    }

    @Override
    public CompletableFuture<Void> deleteConfigMap(String configMapName) {
        // the only time, the delete method returns false is due to a 404 HTTP status which is
        // returned if the underlying resource doesn't exist
        return CompletableFuture.runAsync(
                () -> this.internalClient.configMaps().withName(configMapName).delete(),
                kubeClientExecutorService);
    }

    @Override
    public KubernetesConfigMapSharedWatcher createConfigMapSharedWatcher(String name) {
        LOG.info("Creating configmap shared watcher for {}.", name);
        return new KubernetesConfigMapSharedInformer(this.internalClient, name);
    }

    @Override
    public void close() {
        this.internalClient.close();
        ExecutorUtils.gracefulShutdown(5, TimeUnit.SECONDS, this.kubeClientExecutorService);
    }

    @Override
    public KubernetesPod loadPodFromTemplateFile(File file) {
        if (!file.exists()) {
            throw new FlinkRuntimeException(
                    String.format("Pod template file %s does not exist.", file));
        }
        return new KubernetesPod(this.internalClient.pods().load(file).item());
    }

    @Override
    public CompletableFuture<Void> updateServiceTargetPort(
            String serviceName, String portName, int targetPort) {
        LOG.debug("Update {} target port to {}", portName, targetPort);
        return CompletableFuture.runAsync(
                () ->
                        getService(serviceName)
                                .ifPresent(
                                        service -> {
                                            final Service updatedService =
                                                    new ServiceBuilder(
                                                                    service.getInternalResource())
                                                            .editSpec()
                                                            .editMatchingPort(
                                                                    servicePortBuilder ->
                                                                            servicePortBuilder
                                                                                    .build()
                                                                                    .getName()
                                                                                    .equals(
                                                                                            portName))
                                                            .withTargetPort(
                                                                    new IntOrString(targetPort))
                                                            .endPort()
                                                            .endSpec()
                                                            .build();
                                            this.internalClient
                                                    .services()
                                                    .withName(serviceName)
                                                    .replace(updatedService);
                                        }),
                kubeClientExecutorService);
    }

    private void setOwnerReference(HasMetadata kubernetesResource, List<HasMetadata> resources) {
        final OwnerReference deploymentOwnerReference =
                new OwnerReferenceBuilder()
                        .withName(kubernetesResource.getMetadata().getName())
                        .withApiVersion(kubernetesResource.getApiVersion())
                        .withUid(kubernetesResource.getMetadata().getUid())
                        .withKind(kubernetesResource.getKind())
                        .withController(true)
                        .withBlockOwnerDeletion(true)
                        .build();
        resources.forEach(
                resource ->
                        resource.getMetadata()
                                .setOwnerReferences(
                                        Collections.singletonList(deploymentOwnerReference)));
    }

    @Override
    public CompletableFuture<Void> updateIngressServicePort(String ingressName, int targetPort) {
        LOG.info("Update ingress {} service port to {}", ingressName, targetPort);
        return CompletableFuture.runAsync(
                () ->
                        getIngress(ingressName)
                                .ifPresent(
                                        ingress -> {
                                            final Ingress updatedIngress =
                                                    new IngressBuilder(ingress)
                                                            .editSpec()
                                                            .editFirstRule()
                                                            .editHttp()
                                                            .editFirstPath()
                                                            .editBackend()
                                                            .editServicePort()
                                                            .withValue(targetPort)
                                                            .endServicePort()
                                                            .endBackend()
                                                            .endPath()
                                                            .endHttp()
                                                            .endRule()
                                                            .endSpec()
                                                            .build();
                                            this.internalClient
                                                    .network()
                                                    .ingress()
                                                    .withName(ingressName)
                                                    .patch(updatedIngress);
                                        }),
                kubeClientExecutorService);
    }

    private Optional<Ingress> getIngress(String ingressName) {
        final Ingress ingress =
                this.internalClient
                        .network()
                        .ingress()
                        .inNamespace(this.namespace)
                        .withName(ingressName)
                        .get();
        if (ingress == null) {
            LOG.error("Service {} does not exist", ingressName);
            return Optional.empty();
        }
        return Optional.of(ingress);
    }

    @Override
    public CompletableFuture<Void> createOrPatchTaskGroup(KubernetesTaskGroup taskGroup) {
        return CompletableFuture.runAsync(
                () -> {
                    if (LOG.isDebugEnabled()) {
                        LOG.debug(
                                "Start to creating or updating taskgroup with spec {}{}",
                                System.lineSeparator(),
                                KubernetesUtils.tryToGetPrettyPrintYaml(
                                        taskGroup.getInternalResource()));
                    } else {
                        LOG.info("Start to creating or updating taskgroup {}", taskGroup);
                    }

                    if (taskGroup.isFromServer()) {
                        // JSON Merge Patch (RFC 7396): only fields present in the patch body are
                        // updated; absent fields remain unchanged on the server. The caller is
                        // responsible for building a minimal patch object that contains only the
                        // fields intended to be modified (e.g. spec.indexNumbers).
                        internalClient
                                .resources(TaskGroup.class, TaskGroupList.class)
                                .withName(taskGroup.getName())
                                .patch(
                                        PatchContext.of(PatchType.JSON_MERGE),
                                        taskGroup.getInternalResource());
                    } else {
                        setOwnerReference(
                                checkNotNull(getOrRequestMasterResource()),
                                Collections.singletonList(taskGroup.getInternalResource()));
                        internalClient.resource(taskGroup.getInternalResource()).create();
                    }
                },
                kubeClientExecutorService);
    }

    @Override
    public Optional<KubernetesTaskGroup> getTaskGroup(String taskGroupName) {
        TaskGroup taskGroup =
                internalClient.resources(TaskGroup.class).withName(taskGroupName).get();
        if (taskGroup == null) {
            LOG.warn("TaskGroup {} not exist", taskGroupName);
            return Optional.empty();
        }
        return Optional.of(new KubernetesTaskGroup(taskGroup, true));
    }

    @Override
    public CompletableFuture<Void> deleteTaskGroup(String taskGroupName) {
        return CompletableFuture.runAsync(
                () -> internalClient.resources(TaskGroup.class).withName(taskGroupName).delete());
    }

    @Override
    public Optional<KubernetesJobSchedulePolicy> getJobSchedulePolicy(String clusterId) {
        JobSchedulePolicy jobSchedulePolicy =
                internalClient.resources(JobSchedulePolicy.class).withName(clusterId).get();

        if (jobSchedulePolicy == null) {
            LOG.warn("JobSchedulePolicy {} not exist", clusterId);
            return Optional.empty();
        }

        return Optional.of(new KubernetesJobSchedulePolicy(jobSchedulePolicy));
    }

    @Override
    public Optional<UnitedJob> getUnitedJob() {
        return Optional.ofNullable(
                internalClient
                        .resources(UnitedJob.class)
                        .withName(KubernetesUtils.getDeploymentName(clusterId))
                        .get());
    }

    @Override
    public List<KubernetesTaskGroup> getTaskGroupsWithLabels(Map<String, String> labels) {
        List<TaskGroup> taskGroupList =
                internalClient
                        .resources(TaskGroup.class)
                        .withLabels(labels)
                        .list(
                                new ListOptionsBuilder()
                                        .withResourceVersion(KUBERNETES_ZERO_RESOURCE_VERSION)
                                        .build())
                        .getItems();

        if (CollectionUtil.isNullOrEmpty(taskGroupList)) {
            return Collections.emptyList();
        }
        return taskGroupList.stream()
                .map(taskGroup -> new KubernetesTaskGroup(taskGroup, true))
                .collect(Collectors.toList());
    }

    @Override
    public CompletableFuture<Void> addLabelsToUnitedJob(Map<String, String> labels) {
        return CompletableFuture.runAsync(
                () ->
                        getUnitedJob()
                                .ifPresent(
                                        unitedJob -> {
                                            unitedJob.getMetadata().getLabels().putAll(labels);
                                            LOG.info(
                                                    "Update united-job {} labels to {}",
                                                    unitedJob.getMetadata().getName(),
                                                    unitedJob.getMetadata().getLabels());

                                            internalClient.resource(unitedJob).patch();
                                        }));
    }

    @Override
    public CompletableFuture<Void> updateJobSchedulePolicy(
            KubernetesJobSchedulePolicy kubernetesJobSchedulePolicy) {
        // JSON Merge Patch (RFC 7396): only fields present in the patch body are updated;
        // absent fields remain unchanged on the server. The caller is responsible for
        // building a minimal patch object that contains only the fields intended to be
        // modified (e.g. spec.excludeNodes).
        return CompletableFuture.runAsync(
                () ->
                        internalClient
                                .resources(JobSchedulePolicy.class, JobSchedulePolicyList.class)
                                .withName(kubernetesJobSchedulePolicy.getName())
                                .patch(
                                        PatchContext.of(PatchType.JSON_MERGE),
                                        kubernetesJobSchedulePolicy.getInternalResource()),
                kubeClientExecutorService);
    }

    @Override
    public void deregisterUnitedJob(String clusterId, String finalState, String diagnostics) {
        Optional<UnitedJob> optionalUnitedJob = getUnitedJob();
        if (!optionalUnitedJob.isPresent()) {
            LOG.error("Deregister united-job {} failed, job not found", clusterId);
            return;
        }

        optionalUnitedJob.ifPresent(
                unitedJob -> {
                    Map<String, String> finalStateMap = new HashMap<>();
                    finalStateMap.put(
                            Constants.ANNOTATION_UNITED_JOB_FINAL_STATE_PHASE, finalState);
                    finalStateMap.put(
                            Constants.ANNOTATION_UNITED_JOB_FINAL_STATE_MESSAGE, diagnostics);
                    String finalStateJson = new Gson().toJson(finalStateMap);
                    unitedJob
                            .getMetadata()
                            .getAnnotations()
                            .put(Constants.ANNOTATION_KEY_UNITED_JOB_FINAL_STATE, finalStateJson);
                    LOG.info(
                            "Update united-job {} final state to {}, annotations {}",
                            clusterId,
                            finalStateJson,
                            unitedJob.getMetadata().getAnnotations());
                    internalClient.resources(UnitedJob.class).withName(clusterId).patch(unitedJob);
                });
    }
}
