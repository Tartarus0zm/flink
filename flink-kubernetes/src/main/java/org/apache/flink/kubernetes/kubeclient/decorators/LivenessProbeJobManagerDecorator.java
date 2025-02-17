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
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesJobManagerParameters;
import org.apache.flink.kubernetes.utils.Constants;

import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.ContainerBuilder;

/** Initialize liveness probe to detect the JobManager is alive. */
public class LivenessProbeJobManagerDecorator extends AbstractKubernetesStepDecorator {
    private final KubernetesJobManagerParameters kubernetesJobManagerParameters;

    public LivenessProbeJobManagerDecorator(
            KubernetesJobManagerParameters kubernetesJobManagerParameters) {
        this.kubernetesJobManagerParameters = kubernetesJobManagerParameters;
    }

    @Override
    public FlinkPod decorateFlinkPod(FlinkPod flinkPod) {
        boolean livenessProbeEnable =
                kubernetesJobManagerParameters
                        .getFlinkConfiguration()
                        .getBoolean(KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_ENABLE);
        if (!livenessProbeEnable) {
            return flinkPod;
        }

        return new FlinkPod.Builder(flinkPod)
                .withMainContainer(decorateMainContainer(flinkPod.getMainContainer()))
                .build();
    }

    private Container decorateMainContainer(Container container) {
        final ContainerBuilder mainContainerBuilder = new ContainerBuilder(container);
        mainContainerBuilder
                .withNewLivenessProbe()
                .withNewExec()
                .withCommand(Constants.KUBERNETES_LIVENESS_PROBE_SCRIPT_PATH)
                .endExec()
                .withInitialDelaySeconds(
                        kubernetesJobManagerParameters.getIntegerFromConfig(
                                KubernetesConfigOptions
                                        .JOB_MANAGER_LIVENESS_PROBE_INITIAL_DELAY_SECONDS))
                .withPeriodSeconds(
                        kubernetesJobManagerParameters.getIntegerFromConfig(
                                KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_PERIOD_SECONDS))
                .withTimeoutSeconds(
                        kubernetesJobManagerParameters.getIntegerFromConfig(
                                KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_TIMEOUT_SECONDS))
                .withFailureThreshold(
                        kubernetesJobManagerParameters.getIntegerFromConfig(
                                KubernetesConfigOptions
                                        .JOB_MANAGER_LIVENESS_PROBE_FAILURE_THRESHOLD))
                .endLivenessProbe();
        return mainContainerBuilder.build();
    }
}
