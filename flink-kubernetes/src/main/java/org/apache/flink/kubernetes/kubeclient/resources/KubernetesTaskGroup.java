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
import vo.io.kwai.batch.v1alpha1.TaskGroupSpec;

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
        return Optional.ofNullable(getInternalResource().getSpec())
                .map(TaskGroupSpec::getIndexNumbers)
                .orElseGet(ArrayList::new);
    }

    public void setIndexNumbers(List<String> indexNumbers) {
        getInternalResource().getSpec().setIndexNumbers(indexNumbers);
    }

    public PodTemplateSpec getPodTemplate() {
        return (PodTemplateSpec) getInternalResource().getSpec().getTemplate().getValue();
    }

    public List<String> getCreatedIndexNumbers() {
        if (!fromServer || getInternalResource().getStatus() == null) {
            return new ArrayList<>();
        }
        return Optional.ofNullable(getInternalResource().getStatus().getCreatedIndexNumbers())
                .orElseGet(ArrayList::new);
    }

    public Map<String, List<String>> getTaskStatus() {
        if (!fromServer || getInternalResource().getStatus() == null) {
            return new HashMap<>();
        }
        return Optional.ofNullable(getInternalResource().getStatus().getTaskStatus())
                .orElseGet(HashMap::new);
    }

    /**
     * Returns the annotations of this TaskGroup. Returns an empty map if no annotations are set.
     *
     * <p>When {@code fromServer=true}, returns the actual annotations stored on the K8s server.
     * When {@code fromServer=false}, returns whatever was set before calling
     * createOrPatchTaskGroup.
     */
    public Map<String, String> getAnnotations() {
        return Optional.ofNullable(getInternalResource().getMetadata().getAnnotations())
                .orElseGet(HashMap::new);
    }

    /**
     * Puts a single annotation key-value pair. Creates the annotations map if it does not exist.
     * This is the preferred method for adding a single annotation without overwriting others.
     */
    public void putAnnotation(String key, String value) {
        Map<String, String> annotations = getInternalResource().getMetadata().getAnnotations();
        if (annotations == null) {
            annotations = new HashMap<>();
            getInternalResource().getMetadata().setAnnotations(annotations);
        }
        annotations.put(key, value);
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
