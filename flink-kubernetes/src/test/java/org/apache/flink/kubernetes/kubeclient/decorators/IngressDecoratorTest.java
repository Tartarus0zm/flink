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

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.networking.v1beta1.Ingress;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** General tests for the {@link IngressDecoratorTest}. */
class IngressDecoratorTest extends KubernetesJobManagerTestBase {
    private IngressDecorator ingressDecorator;

    @Override
    protected void onSetup() throws Exception {
        super.onSetup();
        this.flinkConfig.set(KubernetesConfigOptions.INGRESS_PATH_PREFIX, "test-k8s");
        this.ingressDecorator = new IngressDecorator(this.kubernetesJobManagerParameters);
    }

    @Test
    void testBuildAccompanyingKubernetesResources() throws IOException {
        final List<HasMetadata> resources =
                this.ingressDecorator.buildAccompanyingKubernetesResources();
        assertThat(resources).hasSize(1);
        assertThat(resources.get(0)).isInstanceOf(Ingress.class);

        final Ingress ingress = (Ingress) resources.get(0);
        assertThat(ingress.getApiVersion()).isEqualTo(Constants.NETWORKING_API_VERSION);
        assertThat(ingress.getKind()).isEqualTo(Constants.KIND_INGRESS);
        assertThat(ingress.getMetadata().getName())
                .isEqualTo(IngressDecorator.getIngressName(CLUSTER_ID));

        final Map<String, String> expectedLabels = getCommonLabels();
        assertThat(ingress.getMetadata().getLabels()).isEqualTo(expectedLabels);

        assertThat(ingress.getMetadata().getAnnotations())
                .isEqualTo(this.flinkConfig.get(KubernetesConfigOptions.INGRESS_ANNOTATIONS));

        assertThat(
                        ingress.getSpec()
                                .getRules()
                                .get(0)
                                .getHttp()
                                .getPaths()
                                .get(0)
                                .getBackend()
                                .getServiceName())
                .isEqualTo(ExternalServiceDecorator.getExternalServiceName(CLUSTER_ID));

        assertThat(
                        ingress.getSpec()
                                .getRules()
                                .get(0)
                                .getHttp()
                                .getPaths()
                                .get(0)
                                .getBackend()
                                .getServicePort())
                .isEqualTo(new IntOrString(REST_PORT));

        String ingressPathPrefix =
                this.flinkConfig.getString(KubernetesConfigOptions.INGRESS_PATH_PREFIX);

        assertThat(ingress.getSpec().getRules().get(0).getHttp().getPaths().get(0).getPath())
                .isEqualTo("/" + ingressPathPrefix + "/" + CLUSTER_ID + "/(.*)");
    }
}
