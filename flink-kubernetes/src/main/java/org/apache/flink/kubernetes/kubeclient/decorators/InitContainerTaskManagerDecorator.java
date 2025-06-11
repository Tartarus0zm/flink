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

package org.apache.flink.kubernetes.kubeclient.decorators;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.kubeclient.FlinkPod;
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesTaskManagerParameters;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.kubernetes.utils.KubernetesUtils;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.EnvVarSourceBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;

import java.util.List;

import static org.apache.flink.kubernetes.utils.Constants.API_VERSION;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Add init-container for the TaskManager {@link org.apache.flink.kubernetes.kubeclient.FlinkPod}.
 */
public class InitContainerTaskManagerDecorator extends AbstractKubernetesStepDecorator {
    private final KubernetesTaskManagerParameters kubernetesTaskManagerParameters;

    public InitContainerTaskManagerDecorator(
            KubernetesTaskManagerParameters kubernetesTaskManagerParameters) {
        this.kubernetesTaskManagerParameters = checkNotNull(kubernetesTaskManagerParameters);
    }

    @Override
    public FlinkPod decorateFlinkPod(FlinkPod flinkPod) {
        PodBuilder podBuilder =
                new PodBuilder(flinkPod.getPodWithoutMainContainer())
                        .editOrNewSpec()
                        .withInitContainers(getInitContainer(flinkPod))
                        .endSpec();
        return new FlinkPod.Builder(flinkPod).withPod(podBuilder.build()).build();
    }

    /**
     * Use init container to download job jar for {@link
     * org.apache.flink.configuration.PipelineOptions#JARS}.
     *
     * @param flinkPod \
     * @return init-container
     */
    private Container getInitContainer(FlinkPod flinkPod) {
        Configuration flinkConfig = kubernetesTaskManagerParameters.getFlinkConfiguration();

        // init-image
        final String initImage =
                KubernetesUtils.resolveUserDefinedValue(
                        flinkConfig,
                        KubernetesConfigOptions.INIT_CONTAINER_ARTIFACT_IMAGE,
                        flinkConfig.getString(
                                KubernetesConfigOptions.INIT_CONTAINER_ARTIFACT_IMAGE),
                        flinkPod.getMainContainer().getImage(),
                        "init container image");

        final String imagePullPolicy =
                KubernetesUtils.resolveUserDefinedValue(
                        flinkConfig,
                        KubernetesConfigOptions.CONTAINER_IMAGE_PULL_POLICY,
                        kubernetesTaskManagerParameters.getImagePullPolicy().name(),
                        flinkPod.getMainContainer().getImagePullPolicy(),
                        "inti container image pull policy");

        return new ContainerBuilder()
                .withName(Constants.KUBERNETES_INIT_CONTAINER_ARTIFACT)
                .withImage(initImage)
                .withImagePullPolicy(imagePullPolicy)
                .withCommand(kubernetesTaskManagerParameters.getContainerEntrypoint())
                .withArgs(getInitCommandArgs())
                .addAllToVolumeMounts(
                        kubernetesTaskManagerParameters.getVolumeMountsFromMainContainer(flinkPod))
                .addAllToEnv(kubernetesTaskManagerParameters.getCustomizedEnvs())
                .addNewEnv()
                .withName(Constants.ENV_FLINK_POD_NAME)
                .withValueFrom(
                        new EnvVarSourceBuilder()
                                .withNewFieldRef(API_VERSION, "metadata.name")
                                .build())
                .endEnv()
                .build();
    }

    private List<String> getInitCommandArgs() {
        return KubernetesUtils.getStartCommandWithBashWrapper(
                Constants.KUBERNETES_INIT_CONTAINER_SCRIPT_PATH
                        + " "
                        + Constants.LABEL_COMPONENT_TASK_MANAGER);
    }
}
