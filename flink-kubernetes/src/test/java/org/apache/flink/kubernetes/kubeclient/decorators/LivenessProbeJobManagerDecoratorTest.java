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
import org.apache.flink.kubernetes.kubeclient.KubernetesJobManagerTestBase;
import org.apache.flink.kubernetes.utils.Constants;

import io.fabric8.kubernetes.api.model.Probe;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Test of {@link LivenessProbeJobManagerDecorator}. */
class LivenessProbeJobManagerDecoratorTest extends KubernetesJobManagerTestBase {
    private LivenessProbeJobManagerDecorator livenessProbeJobManagerDecorator;

    @Override
    protected void onSetup() throws Exception {
        super.onSetup();
        livenessProbeJobManagerDecorator =
                new LivenessProbeJobManagerDecorator(kubernetesJobManagerParameters);
    }

    @Test
    void testIsDecorateLivenessProbeJobManagerDecorator() {
        Probe livenessProbe =
                livenessProbeJobManagerDecorator
                        .decorateFlinkPod(baseFlinkPod)
                        .getMainContainer()
                        .getLivenessProbe();
        assertThat(livenessProbe).isNotNull();

        assertThat(livenessProbe.getExec().getCommand()).hasSize(1);
        assertThat(livenessProbe.getExec().getCommand().get(0))
                .isEqualTo(Constants.KUBERNETES_LIVENESS_PROBE_SCRIPT_PATH);
        assertThat(livenessProbe.getInitialDelaySeconds())
                .isEqualTo(
                        KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_INITIAL_DELAY_SECONDS
                                .defaultValue());
        assertThat(livenessProbe.getPeriodSeconds())
                .isEqualTo(
                        KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_PERIOD_SECONDS
                                .defaultValue());
        assertThat(livenessProbe.getTimeoutSeconds())
                .isEqualTo(
                        KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_TIMEOUT_SECONDS
                                .defaultValue());
        assertThat(livenessProbe.getFailureThreshold())
                .isEqualTo(
                        KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_FAILURE_THRESHOLD
                                .defaultValue());
    }

    @Test
    void testSkipDecorateLivenessProbeJobManagerDecorator() {
        flinkConfig.setBoolean(KubernetesConfigOptions.JOB_MANAGER_LIVENESS_PROBE_ENABLE, false);
        Probe livenessProbe =
                livenessProbeJobManagerDecorator
                        .decorateFlinkPod(baseFlinkPod)
                        .getMainContainer()
                        .getLivenessProbe();
        assertThat(livenessProbe).isNull();
    }
}
