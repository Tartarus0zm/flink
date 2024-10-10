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

import org.apache.flink.kubernetes.kubeclient.KubernetesJobManagerTestBase;

import io.fabric8.kubernetes.api.model.HasMetadata;
import org.junit.jupiter.api.Test;
import vo.io.kwai.batch.v1alpha1.JobSchedulePolicy;

import java.io.IOException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** General tests for the {@link JobSchedulePolicyJobManagerDecorator}. */
public class JobSchedulePolicyJobManagerDecoratorTest extends KubernetesJobManagerTestBase {
    private JobSchedulePolicyJobManagerDecorator jobSchedulePolicyJobManagerDecorator;

    @Override
    protected void onSetup() throws Exception {
        super.onSetup();

        jobSchedulePolicyJobManagerDecorator =
                new JobSchedulePolicyJobManagerDecorator(kubernetesJobManagerParameters);
    }

    @Test
    void testBuildAccompanyingKubernetesCustomResources() throws IOException {
        List<HasMetadata> resources =
                jobSchedulePolicyJobManagerDecorator.buildAccompanyingKubernetesResources();
        assertThat(resources).hasSize(1);
        JobSchedulePolicy jobSchedulePolicy = (JobSchedulePolicy) resources.get(0);
        assertThat(jobSchedulePolicy.getMetadata().getName())
                .isEqualTo(kubernetesJobManagerParameters.getClusterId());
        assertThat(jobSchedulePolicy.getSpec().getExcludeNodes()).hasSize(0);
    }
}
