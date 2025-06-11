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
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.kubernetes.kubeclient.FlinkPod;
import org.apache.flink.kubernetes.kubeclient.decorators.CmdTaskManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.EnvSecretsDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.FlinkConfMountDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.HadoopConfMountDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.InitContainerTaskManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.InitTaskManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.JobSchedulePolicyTaskManagerDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.KerberosMountDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.KubernetesStepDecorator;
import org.apache.flink.kubernetes.kubeclient.decorators.MountSecretsDecorator;
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesTaskGroupParameters;
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesTaskManagerParameters;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesPod;
import org.apache.flink.kubernetes.kubeclient.resources.KubernetesTaskGroup;
import org.apache.flink.util.Preconditions;

import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.ObjectMetaBuilder;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodTemplateSpecBuilder;
import vo.io.kwai.batch.v1alpha1.AnyType;
import vo.io.kwai.batch.v1alpha1.TaskGroup;
import vo.io.kwai.batch.v1alpha1.TaskGroupSpec;

import javax.annotation.Nonnull;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.flink.kubernetes.configuration.KubernetesConfigOptions.KUBERNETES_HADOOP_CONF_MOUNT_DECORATOR_ENABLED;
import static org.apache.flink.kubernetes.configuration.KubernetesConfigOptions.KUBERNETES_KERBEROS_MOUNT_DECORATOR_ENABLED;

/** Utility class for constructing the TaskManager Pod on the JobManager. */
public class KubernetesTaskManagerFactory {

    public static KubernetesPod buildTaskManagerKubernetesPod(
            FlinkPod podTemplate, KubernetesTaskManagerParameters kubernetesTaskManagerParameters) {
        return buildKubernetesPod(podTemplate, kubernetesTaskManagerParameters);
    }

    @Nonnull
    private static KubernetesPod buildKubernetesPod(
            FlinkPod podTemplate, KubernetesTaskManagerParameters kubernetesTaskManagerParameters) {
        FlinkPod flinkPod = Preconditions.checkNotNull(podTemplate).copy();

        final List<KubernetesStepDecorator> stepDecorators =
                new ArrayList<>(
                        Arrays.asList(
                                new InitTaskManagerDecorator(kubernetesTaskManagerParameters),
                                new EnvSecretsDecorator(kubernetesTaskManagerParameters),
                                new MountSecretsDecorator(kubernetesTaskManagerParameters),
                                new CmdTaskManagerDecorator(kubernetesTaskManagerParameters),
                                new JobSchedulePolicyTaskManagerDecorator(
                                        kubernetesTaskManagerParameters)));

        Configuration configuration = kubernetesTaskManagerParameters.getFlinkConfiguration();
        if (configuration.getBoolean(KUBERNETES_HADOOP_CONF_MOUNT_DECORATOR_ENABLED)) {
            stepDecorators.add(new HadoopConfMountDecorator(kubernetesTaskManagerParameters));
        }
        if (configuration.getBoolean(KUBERNETES_KERBEROS_MOUNT_DECORATOR_ENABLED)) {
            stepDecorators.add(new KerberosMountDecorator(kubernetesTaskManagerParameters));
        }

        stepDecorators.add(new FlinkConfMountDecorator(kubernetesTaskManagerParameters));

        if (configuration.getBoolean(
                PipelineOptions.APPLICATION_CLASSPATH_USER_ARTIFACTS_ENABLED)) {
            stepDecorators.add(
                    new InitContainerTaskManagerDecorator(kubernetesTaskManagerParameters));
        }

        for (KubernetesStepDecorator stepDecorator : stepDecorators) {
            flinkPod = stepDecorator.decorateFlinkPod(flinkPod);
        }

        final Pod resolvedPod =
                new PodBuilder(flinkPod.getPodWithoutMainContainer())
                        .editOrNewSpec()
                        .addToContainers(flinkPod.getMainContainer())
                        .endSpec()
                        .build();

        return new KubernetesPod(resolvedPod);
    }

    public static KubernetesTaskGroup buildTaskGroup(
            FlinkPod podTemplate, KubernetesTaskGroupParameters kubernetesTaskGroupParameters) {
        KubernetesPod kubernetesPod =
                buildKubernetesPod(
                        podTemplate, kubernetesTaskGroupParameters.getTaskManagerParameters());

        TaskGroup taskGroup = new TaskGroup();
        ObjectMeta taskGroupMetadata =
                new ObjectMetaBuilder()
                        .withName(kubernetesTaskGroupParameters.getTaskGroupName())
                        .withLabels(
                                kubernetesTaskGroupParameters
                                        .getTaskManagerParameters()
                                        .getLabels())
                        .withAnnotations(
                                kubernetesTaskGroupParameters
                                        .getTaskManagerParameters()
                                        .getAnnotations())
                        .build();
        TaskGroupSpec taskGroupSpec = new TaskGroupSpec();
        taskGroupSpec.setIndexNumbers(kubernetesTaskGroupParameters.getTaskGroupIndexNumbers());
        taskGroupSpec.setTemplate(
                new AnyType(
                        new PodTemplateSpecBuilder()
                                .withMetadata(kubernetesPod.getInternalResource().getMetadata())
                                .withSpec(kubernetesPod.getInternalResource().getSpec())
                                .build()));

        taskGroup.setMetadata(taskGroupMetadata);
        taskGroup.setSpec(taskGroupSpec);
        return new KubernetesTaskGroup(taskGroup);
    }
}
