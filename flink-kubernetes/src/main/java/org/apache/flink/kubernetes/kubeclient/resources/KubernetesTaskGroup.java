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

import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import vo.io.kwai.batch.v1alpha1.TaskGroup;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Represent TaskGroup resource in kubernetes. */
public class KubernetesTaskGroup extends KubernetesResource<TaskGroup> {
    private final boolean fromServer;

    public KubernetesTaskGroup(TaskGroup internalResource) {
        this(internalResource, false);
    }

    public KubernetesTaskGroup(TaskGroup internalResource, boolean fromServer) {
        super(internalResource);
        this.fromServer = fromServer;
    }

    public String getName() {
        return getInternalResource().getMetadata().getName();
    }

    public List<String> getIndexNumbers() {
        return Optional.ofNullable(getInternalResource().getSpec().getIndexNumbers())
                .orElseGet(ArrayList::new);
    }

    public void setIndexNumbers(List<String> indexNumbers) {
        getInternalResource().getSpec().setIndexNumbers(indexNumbers);
    }

    public PodTemplateSpec getPodTemplate() {
        return (PodTemplateSpec) getInternalResource().getSpec().getTemplate().getValue();
    }

    public List<String> getCreatedIndexNumbers() {
        return Optional.ofNullable(
                        fromServer
                                ? getInternalResource().getStatus().getCreatedIndexNumbers()
                                : null)
                .orElseGet(ArrayList::new);
    }

    public Map<String, List<String>> getTaskStatus() {
        return Optional.ofNullable(
                        fromServer ? getInternalResource().getStatus().getTaskStatus() : null)
                .orElseGet(HashMap::new);
    }

    public boolean isFromServer() {
        return fromServer;
    }

    @Override
    public String toString() {
        return "TaskGroup: "
                + getName()
                + System.lineSeparator()
                + "    indexNumber: "
                + getIndexNumbers()
                + System.lineSeparator()
                + "    CreatedIndexNumbers: "
                + getCreatedIndexNumbers()
                + System.lineSeparator()
                + "    TaskStatus: "
                + getTaskStatus();
    }
}
