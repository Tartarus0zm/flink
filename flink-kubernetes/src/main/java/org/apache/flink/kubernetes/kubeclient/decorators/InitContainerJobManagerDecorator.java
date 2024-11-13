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
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesJobManagerParameters;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.kubernetes.utils.KubernetesUtils;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;
import io.fabric8.kubernetes.api.model.EnvVarSourceBuilder;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.apache.flink.kubernetes.utils.Constants.API_VERSION;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Add init-container for the JobManager {@link org.apache.flink.kubernetes.kubeclient.FlinkPod}.
 */
public class InitContainerJobManagerDecorator extends AbstractKubernetesStepDecorator {
    private final KubernetesJobManagerParameters kubernetesJobManagerParameters;

    public InitContainerJobManagerDecorator(
            KubernetesJobManagerParameters kubernetesJobManagerParameters) {
        this.kubernetesJobManagerParameters = checkNotNull(kubernetesJobManagerParameters);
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
        Configuration flinkConfig = kubernetesJobManagerParameters.getFlinkConfiguration();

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
                        kubernetesJobManagerParameters.getImagePullPolicy().name(),
                        flinkPod.getMainContainer().getImagePullPolicy(),
                        "inti container image pull policy");

        return new ContainerBuilder()
                .withName(Constants.KUBERNETES_INIT_CONTAINER_ARTIFACT)
                .withImage(initImage)
                .withImagePullPolicy(imagePullPolicy)
                .withCommand(kubernetesJobManagerParameters.getContainerEntrypoint())
                .withArgs(getInitCommandArgs())
                .addAllToVolumeMounts(getVolumeMountsFromMainContainer(flinkPod))
                .addAllToEnv(kubernetesJobManagerParameters.getCustomizedEnvVars())
                .addNewEnv()
                .withName(Constants.ENV_FLINK_POD_NAME)
                .withValueFrom(
                        new EnvVarSourceBuilder()
                                .withNewFieldRef(API_VERSION, "metadata.name")
                                .build())
                .endEnv()
                .build();
    }

    private List<VolumeMount> getVolumeMountsFromMainContainer(FlinkPod flinkPod) {
        List<String> initContainerVolumes =
                new ArrayList<>(
                        Arrays.asList(
                                Constants.FLINK_CONF_VOLUME,
                                Constants.FLINK_APP_DIR_VOLUME,
                                Constants.FLINK_LOG_DIR_VOLUME));
        List<String> addVolumes =
                kubernetesJobManagerParameters
                        .getFlinkConfiguration()
                        .get(KubernetesConfigOptions.INIT_CONTAINER_ARTIFACT_ADD_VOLUMES);
        if (addVolumes != null) {
            initContainerVolumes.addAll(addVolumes);
        }

        return flinkPod.getMainContainer().getVolumeMounts().stream()
                .filter(volumeMount -> initContainerVolumes.contains(volumeMount.getName()))
                .collect(Collectors.toList());
    }

    private List<String> getInitCommandArgs() {
        return KubernetesUtils.getStartCommandWithBashWrapper(
                Constants.KUBERNETES_INIT_CONTAINER_SCRIPT_PATH);
    }
}
