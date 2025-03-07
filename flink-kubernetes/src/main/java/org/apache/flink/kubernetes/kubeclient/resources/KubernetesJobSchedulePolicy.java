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

package org.apache.flink.kubernetes.kubeclient.resources;

import vo.io.kwai.batch.v1alpha1.JobSchedulePolicy;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Represent JobSchedulePolicy resource in kubernetes. */
public class KubernetesJobSchedulePolicy extends KubernetesResource<JobSchedulePolicy> {
    public KubernetesJobSchedulePolicy(JobSchedulePolicy internalResource) {
        super(internalResource);
    }

    public String getName() {
        return getInternalResource().getMetadata().getName();
    }

    public Set<String> getExcludeNodes() {
        List<String> excludeNodes = getInternalResource().getSpec().getExcludeNodes();
        return excludeNodes != null ? new HashSet<>(excludeNodes) : new HashSet<>();
    }

    public void setExcludeNodes(Set<String> blockedNodes) {
        getInternalResource()
                .getSpec()
                .setExcludeNodes(
                        blockedNodes != null ? new ArrayList<>(blockedNodes) : new ArrayList<>());
    }
}
