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

import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.kubeclient.FlinkPod;
import org.apache.flink.kubernetes.kubeclient.KubernetesJobManagerTestBase;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.kubernetes.utils.KubernetesUtils;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.EnvVarSourceBuilder;
import io.fabric8.kubernetes.api.model.VolumeMount;
import io.fabric8.kubernetes.api.model.VolumeMountBuilder;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.apache.flink.kubernetes.utils.Constants.API_VERSION;
import static org.apache.flink.kubernetes.utils.Constants.FLINK_CONF_VOLUME;
import static org.assertj.core.api.Assertions.assertThat;

/** Test of {@link InitContainerJobManagerDecorator}. */
public class InitContainerJobManagerDecoratorTest extends KubernetesJobManagerTestBase {
    private List<Container> initContainers;

    @Override
    protected void onSetup() throws Exception {
        super.onSetup();

        List<KubernetesStepDecorator> decorators =
                Arrays.asList(
                        new FlinkConfMountDecorator(this.kubernetesJobManagerParameters),
                        new InitContainerJobManagerDecorator(this.kubernetesJobManagerParameters));
        FlinkPod flinkPod = new FlinkPod.Builder(this.baseFlinkPod).build();
        for (KubernetesStepDecorator decorator : decorators) {
            flinkPod = decorator.decorateFlinkPod(flinkPod);
        }

        this.initContainers = flinkPod.getPodWithoutMainContainer().getSpec().getInitContainers();
    }

    @Test
    void testInitContainersMeta() {
        assertThat(initContainers).hasSize(1);
        Container initContainer = initContainers.get(0);
        assertThat(initContainer.getName()).isEqualTo(Constants.KUBERNETES_INIT_CONTAINER_ARTIFACT);
        assertThat(initContainer.getImage())
                .isEqualTo(
                        flinkConfig.getString(
                                KubernetesConfigOptions.INIT_CONTAINER_ARTIFACT_IMAGE));
        assertThat(initContainer.getImagePullPolicy())
                .isEqualTo(
                        flinkConfig
                                .get(KubernetesConfigOptions.CONTAINER_IMAGE_PULL_POLICY)
                                .toString());
        List<EnvVar> customizedEnvVars = kubernetesJobManagerParameters.getCustomizedEnvVars();
        customizedEnvVars.add(
                new EnvVar(
                        Constants.ENV_FLINK_POD_NAME,
                        null,
                        new EnvVarSourceBuilder()
                                .withNewFieldRef(API_VERSION, "metadata.name")
                                .build()));
        assertThat(initContainer.getEnv()).hasSize(customizedEnvVars.size());
        assertThat(initContainer.getEnv()).isEqualTo(customizedEnvVars);
    }

    @Test
    void testCommand() {
        Container initContainer = initContainers.get(0);
        assertThat(initContainer.getCommand())
                .isEqualTo(flinkConfig.get(KubernetesConfigOptions.KUBERNETES_ENTRY_PATH));
        assertThat(initContainer.getArgs())
                .isEqualTo(
                        KubernetesUtils.getStartCommandWithBashWrapper(
                                Constants.KUBERNETES_INIT_CONTAINER_SCRIPT_PATH
                                        + " "
                                        + Constants.LABEL_COMPONENT_JOB_MANAGER));
    }

    @Test
    void testVolumeMount() {
        Container initContainer = initContainers.get(0);
        VolumeMount flinkConfMount =
                new VolumeMountBuilder()
                        .withName(FLINK_CONF_VOLUME)
                        .withMountPath(KubernetesConfigOptions.FLINK_CONF_DIR.defaultValue())
                        .build();
        assertThat(initContainer.getVolumeMounts()).containsExactly(flinkConfMount);
    }
}
