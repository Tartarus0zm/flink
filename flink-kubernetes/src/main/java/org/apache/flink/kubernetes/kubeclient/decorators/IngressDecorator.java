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
import org.apache.flink.kubernetes.kubeclient.parameters.KubernetesJobManagerParameters;
import org.apache.flink.kubernetes.utils.Constants;
import org.apache.flink.kubernetes.utils.KubernetesUtils;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.IntOrString;
import io.fabric8.kubernetes.api.model.networking.v1beta1.HTTPIngressPath;
import io.fabric8.kubernetes.api.model.networking.v1beta1.HTTPIngressRuleValue;
import io.fabric8.kubernetes.api.model.networking.v1beta1.Ingress;
import io.fabric8.kubernetes.api.model.networking.v1beta1.IngressBackend;
import io.fabric8.kubernetes.api.model.networking.v1beta1.IngressRule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

/** Create an Ingress to expose the rest service of Flink JobManagers. */
public class IngressDecorator extends AbstractKubernetesStepDecorator {
    private static final Logger LOG = LoggerFactory.getLogger(IngressDecorator.class);

    private final KubernetesJobManagerParameters kubernetesJobManagerParameters;

    public IngressDecorator(KubernetesJobManagerParameters kubernetesJobManagerParameters) {
        this.kubernetesJobManagerParameters = kubernetesJobManagerParameters;
    }

    @Override
    public List<HasMetadata> buildAccompanyingKubernetesResources() throws IOException {
        if (kubernetesJobManagerParameters.isTaskGroupMode()) {
            return Collections.emptyList();
        }
        String ingressPathPrefix =
                kubernetesJobManagerParameters
                        .getFlinkConfiguration()
                        .getString(KubernetesConfigOptions.INGRESS_PATH_PREFIX);
        LOG.info("k8s ingressPathPrefix is {}", ingressPathPrefix);
        if (ingressPathPrefix == null) {
            return Collections.emptyList();
        }

        final String restServiceName =
                ExternalServiceDecorator.getExternalServiceName(
                        kubernetesJobManagerParameters.getClusterId());

        HTTPIngressPath httpIngressPath = new HTTPIngressPath();
        IntOrString servicePort = new IntOrString(kubernetesJobManagerParameters.getRestPort());
        httpIngressPath.setPath(
                "/"
                        + ingressPathPrefix
                        + "/"
                        + kubernetesJobManagerParameters.getClusterId()
                        + "/(.*)");
        httpIngressPath.setBackend(new IngressBackend(null, restServiceName, servicePort));

        HTTPIngressRuleValue httpIngressRuleValue = new HTTPIngressRuleValue();
        httpIngressRuleValue.setPaths(Collections.singletonList(httpIngressPath));

        IngressRule ingressRule = new IngressRule();
        ingressRule.setHttp(httpIngressRuleValue);

        final Ingress ingress =
                KubernetesUtils.buildUpIngress(ingressRule, kubernetesJobManagerParameters);

        return Collections.singletonList(ingress);
    }

    /** Generate name of the ingress. */
    public static String getIngressName(String clusterId) {
        return clusterId + Constants.FLINK_INGRESS_SERVICE_SUFFIX;
    }
}
