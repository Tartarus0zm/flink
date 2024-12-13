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

import org.apache.flink.client.deployment.ClusterClientFactory;
import org.apache.flink.client.deployment.ClusterClientServiceLoader;
import org.apache.flink.client.deployment.ClusterDescriptor;
import org.apache.flink.client.deployment.DefaultClusterClientServiceLoader;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.DeploymentOptions;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.configuration.KubernetesDeploymentTarget;
import org.apache.flink.kubernetes.executors.KubernetesSessionClusterExecutor;
import org.apache.flink.util.StringUtils;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for the {@link KubernetesClusterClientFactory} discovery. */
class KubernetesClusterClientFactoryTest {

    @Test
    void testKubernetesClusterClientFactoryDiscoveryWithSessionExecutor() {
        testKubernetesClusterClientFactoryDiscoveryHelper(KubernetesSessionClusterExecutor.NAME);
    }

    private void testKubernetesClusterClientFactoryDiscoveryHelper(final String targetName) {
        final Configuration configuration = new Configuration();
        configuration.setString(DeploymentOptions.TARGET, targetName);

        final ClusterClientServiceLoader serviceLoader = new DefaultClusterClientServiceLoader();
        final ClusterClientFactory<String> factory =
                serviceLoader.getClusterClientFactory(configuration);

        assertThat(factory).isInstanceOf(KubernetesClusterClientFactory.class);
    }

    @Test
    void testSetProcessWorkingDirectory() {
        String workingDir = "test/working-dir";
        String clusterId = "test-cluster-id";
        String namespace = "test-namespace";
        testGetProcessWorkingDir(workingDir, namespace, clusterId);
        testGetProcessWorkingDir(null, namespace, clusterId);
        testGetProcessWorkingDir(workingDir, null, clusterId);
        testGetProcessWorkingDir(workingDir, namespace, null);
        testGetProcessWorkingDir(workingDir, null, null);
    }

    private static void testGetProcessWorkingDir(
            String workingDir, String namespace, String clusterId) {
        final Configuration configuration = new Configuration();
        configuration.setString(
                DeploymentOptions.TARGET, KubernetesDeploymentTarget.APPLICATION.getName());
        configuration.setString(
                DeploymentOptions.INTERNAL_TARGET,
                KubernetesDeploymentTarget.APPLICATION.getName());
        if (workingDir != null) {
            configuration.setString(ClusterOptions.PROCESS_WORKING_DIR_BASE, workingDir);
        }
        if (clusterId != null) {
            configuration.setString(KubernetesConfigOptions.CLUSTER_ID, clusterId);
        }
        if (namespace != null) {
            configuration.setString(KubernetesConfigOptions.NAMESPACE, namespace);
        }
        configuration.setBoolean(KubernetesConfigOptions.USE_LOCAL_CONFIG, true);
        configuration.set(KubernetesConfigOptions.AVAILABILITY_ZONE, "test-az");
        configuration.set(KubernetesConfigOptions.QUEUE, "test-queue");

        final ClusterClientServiceLoader serviceLoader = new DefaultClusterClientServiceLoader();
        final ClusterClientFactory<String> factory =
                serviceLoader.getClusterClientFactory(configuration);
        try (final ClusterDescriptor<String> ignored =
                factory.createClusterDescriptor(configuration)) {
            String expect =
                    getExpectProcessWorkingDir(workingDir, namespace, clusterId, configuration);
            assertThat(configuration.getString(ClusterOptions.PROCESS_WORKING_DIR_BASE))
                    .isEqualTo(expect);
        }
    }

    private static String getExpectProcessWorkingDir(
            String workingDir, String namespace, String clusterId, Configuration configuration) {
        String expect = workingDir;
        if (!StringUtils.isNullOrWhitespaceOnly(expect)) {
            expect =
                    expect
                            + "/"
                            + (StringUtils.isNullOrWhitespaceOnly(namespace)
                                    ? KubernetesConfigOptions.NAMESPACE.defaultValue()
                                    : namespace)
                            + "/"
                            + (StringUtils.isNullOrWhitespaceOnly(clusterId)
                                    ? configuration.getString(KubernetesConfigOptions.CLUSTER_ID)
                                    : clusterId);
        }

        return expect;
    }
}
