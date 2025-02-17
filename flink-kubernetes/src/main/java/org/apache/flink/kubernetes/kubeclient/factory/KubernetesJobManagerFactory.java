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

package org.apache.flink.kubernetes.kubeclient.factory;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.kubeclient.FlinkJobManagerSpecification;
import org.apache.flink.kubernetes.kubeclient.FlinkPod;
import org.apache.flink.kubernetes.kubeclient.KubernetesDeploymentSpecification;
import org.apache.flink.kubernetes.kubeclient.decorators.CmdJobManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.EnvSecretsDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.ExternalServiceDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.FlinkConfMountDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.HadoopConfMountDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.IngressDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.InitContainerJobManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.InitJobManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.InternalServiceDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.JobSchedulePolicyJobManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.KerberosMountDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.KubernetesStepDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.LivenessProbeJobManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.MountSecretsDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.PodTemplateMountDecorator;
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesJobManagerParameters;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesOwnerReference;
import org.apache.flink.kubernetes.kubeclient.united.KubernetesUnitedJobSpecification;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.kubernetes.utils.KubernetesUtils;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodTemplateSpecBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import vo.io.kwai.batch.v1alpha1.AnyType;
import vo.io.kwai.batch.v1alpha1.UnitedJob;
import vo.io.kwai.batch.v1alpha1.UnitedJobSpec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.configuration.KubernetesConfigOptions.KUBERNETES_HADOOP_CONF_MOUNT_DECORATOR_ENABLED;
import static org.apache.flink.kubernetes.configuration.KubernetesConfigOptions.KUBERNETES_KERBEROS_MOUNT_DECORATOR_ENABLED;

/**
 * Utility class for constructing all the Kubernetes components on the client-side. This can include
 * the Deployment, the ConfigMap(s), and the Service(s).
 */
public class KubernetesJobManagerFactory {
    public static FlinkJobManagerSpecification<? extends HasMetadata>
            getKubernetesJobManagerSpecification(
                    FlinkPod podTemplate,
                    KubernetesJobManagerParameters kubernetesJobManagerParameters)
                    throws IOException {
        KubernetesConfigOptions.JobManagerComponentType jobManagerComponentType =
                kubernetesJobManagerParameters.getJobManagerComponentType();
        switch (jobManagerComponentType) {
            case Deployment:
                return buildKubernetesDeploymentSpecification(
                        podTemplate, kubernetesJobManagerParameters);
            case UnitedJob:
                return buildKubernetesUnitedJobSpecification(
                        podTemplate, kubernetesJobManagerParameters);
            default:
                throw new FlinkRuntimeException(
                        String.format(
                                "Unknown kubernetes jobmanager component type %s, ensure the configuration kubernetes.jobmanager.component-type is correct",
                                jobManagerComponentType));
        }
    }

    public static KubernetesDeploymentSpecification buildKubernetesDeploymentSpecification(
            FlinkPod podTemplate, KubernetesJobManagerParameters kubernetesJobManagerParameters)
            throws IOException {
        List<HasMetadata> accompanyingResources = new ArrayList<>();
        FlinkPod flinkPod =
                buildFlinkJobManagerPod(
                        kubernetesJobManagerParameters, podTemplate, accompanyingResources);
        final Deployment deployment =
                createJobManagerDeployment(flinkPod, kubernetesJobManagerParameters);

        return new KubernetesDeploymentSpecification(deployment, accompanyingResources);
    }

    public static KubernetesUnitedJobSpecification buildKubernetesUnitedJobSpecification(
            FlinkPod podTemplate, KubernetesJobManagerParameters kubernetesJobManagerParameters)
            throws IOException {
        List<HasMetadata> accompanyingResources = new ArrayList<>();
        FlinkPod flinkPod =
                buildFlinkJobManagerPod(
                        kubernetesJobManagerParameters, podTemplate, accompanyingResources);
        final UnitedJob unitedJob = createUnitedJob(flinkPod, kubernetesJobManagerParameters);

        return new KubernetesUnitedJobSpecification(unitedJob, accompanyingResources);
    }

    private static FlinkPod buildFlinkJobManagerPod(
            KubernetesJobManagerParameters kubernetesJobManagerParameters,
            FlinkPod podTemplate,
            List<HasMetadata> accompanyingResources)
            throws IOException {
        FlinkPod flinkPod = Preconditions.checkNotNull(podTemplate).copy();

        final List<KubernetesStepDecorator> stepDecorators =
                new ArrayList<>(
                        Arrays.asList(
                                new InitJobManagerDecorator(kubernetesJobManagerParameters),
                                new EnvSecretsDecorator(kubernetesJobManagerParameters),
                                new MountSecretsDecorator(kubernetesJobManagerParameters),
                                new CmdJobManagerDecorator(kubernetesJobManagerParameters),
                                new InternalServiceDecorator(kubernetesJobManagerParameters),
                                new ExternalServiceDecorator(kubernetesJobManagerParameters),
                                new IngressDecorator(kubernetesJobManagerParameters),
                                new JobSchedulePolicyJobManagerDecorator(
                                        kubernetesJobManagerParameters),
                                new LivenessProbeJobManagerDecorator(
                                        kubernetesJobManagerParameters)));

        Configuration configuration = kubernetesJobManagerParameters.getFlinkConfiguration();
        if (configuration.getBoolean(KUBERNETES_HADOOP_CONF_MOUNT_DECORATOR_ENABLED)) {
            stepDecorators.add(new HadoopConfMountDecorator(kubernetesJobManagerParameters));
        }
        if (configuration.getBoolean(KUBERNETES_KERBEROS_MOUNT_DECORATOR_ENABLED)) {
            stepDecorators.add(new KerberosMountDecorator(kubernetesJobManagerParameters));
        }

        stepDecorators.addAll(
                Arrays.asList(
                        new FlinkConfMountDecorator(kubernetesJobManagerParameters),
                        new PodTemplateMountDecorator(kubernetesJobManagerParameters),
                        new InitContainerJobManagerDecorator(kubernetesJobManagerParameters)));

        for (KubernetesStepDecorator stepDecorator : stepDecorators) {
            flinkPod = stepDecorator.decorateFlinkPod(flinkPod);
            accompanyingResources.addAll(stepDecorator.buildAccompanyingKubernetesResources());
        }

        return flinkPod;
    }

    private static Deployment createJobManagerDeployment(
            FlinkPod flinkPod, KubernetesJobManagerParameters kubernetesJobManagerParameters) {
        final Pod resolvedPod = getResolvedPod(flinkPod);

        return new DeploymentBuilder()
                .withApiVersion(Constants.APPS_API_VERSION)
                .editOrNewMetadata()
                .withName(
                        KubernetesUtils.getDeploymentName(
                                kubernetesJobManagerParameters.getClusterId()))
                .withAnnotations(kubernetesJobManagerParameters.getAnnotations())
                .withLabels(kubernetesJobManagerParameters.getLabels())
                .withOwnerReferences(
                        kubernetesJobManagerParameters.getOwnerReference().stream()
                                .map(e -> KubernetesOwnerReference.fromMap(e).getInternalResource())
                                .collect(Collectors.toList()))
                .endMetadata()
                .editOrNewSpec()
                .withReplicas(kubernetesJobManagerParameters.getReplicas())
                .editOrNewTemplate()
                .withMetadata(resolvedPod.getMetadata())
                .withSpec(resolvedPod.getSpec())
                .endTemplate()
                .editOrNewSelector()
                .addToMatchLabels(kubernetesJobManagerParameters.getSelectors())
                .endSelector()
                .endSpec()
                .build();
    }

    private static UnitedJob createUnitedJob(
            FlinkPod flinkPod, KubernetesJobManagerParameters kubernetesJobManagerParameters) {
        final Pod resolvedPod = getResolvedPod(flinkPod);

        ObjectMeta metadata =
                new ObjectMetaBuilder()
                        .withName(
                                KubernetesUtils.getDeploymentName(
                                        kubernetesJobManagerParameters.getClusterId()))
                        .withLabels(kubernetesJobManagerParameters.getLabels())
                        .withAnnotations(kubernetesJobManagerParameters.getAnnotations())
                        .addToAnnotations(
                                Constants.JOB_SCHEDULE_POLICY_NAME,
                                kubernetesJobManagerParameters.getClusterId())
                        .build();
        UnitedJobSpec unitedJobSpec = new UnitedJobSpec();
        unitedJobSpec.setManagerTemplate(
                new AnyType(
                        new PodTemplateSpecBuilder()
                                .withMetadata(resolvedPod.getMetadata())
                                .withSpec(resolvedPod.getSpec())
                                .build()));
        unitedJobSpec.setManagerMaxRetry(kubernetesJobManagerParameters.getUnitedJobManagerRetry());

        UnitedJob unitedJob = new UnitedJob();
        unitedJob.setMetadata(metadata);
        unitedJob.setSpec(unitedJobSpec);
        return unitedJob;
    }

    private static Pod getResolvedPod(FlinkPod flinkPod) {
        final Container resolvedMainContainer = flinkPod.getMainContainer();
        return new PodBuilder(flinkPod.getPodWithoutMainContainer())
                .editOrNewSpec()
                .addToContainers(resolvedMainContainer)
                .endSpec()
                .build();
    }
}
