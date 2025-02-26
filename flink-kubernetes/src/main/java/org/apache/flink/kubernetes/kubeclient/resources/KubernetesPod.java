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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.kubernetes.KubernetesResourceManagerDriver;
import org.apache.flink.runtime.resourcemanager.exceptions.ResourceManagerException;

import io.fabric8.kubernetes.api.model.ContainerStateTerminated;
import io.fabric8.kubernetes.api.model.Pod;

import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Represent KubernetesPod resource in kubernetes. */
public class KubernetesPod extends KubernetesResource<Pod> {

    /**
     * This pattern should be updated when {@link
     * KubernetesResourceManagerDriver#TASK_MANAGER_POD_FORMAT} changed.
     */
    private static final Pattern TASK_MANAGER_POD_PATTERN =
            Pattern.compile("\\S+-taskmanager-([\\d]+)-([\\d]+)");

    public KubernetesPod(Pod pod) {
        super(pod);
    }

    public String getName() {
        return this.getInternalResource().getMetadata().getName();
    }

    public String getNodeId() {
        return this.getInternalResource().getSpec().getNodeName();
    }

    public boolean isTerminated() {
        if (getInternalResource().getStatus() != null) {
            final boolean podFailed =
                    PodPhase.Failed.name().equals(getInternalResource().getStatus().getPhase());
            final boolean containersFailed =
                    getInternalResource().getStatus().getContainerStatuses().stream()
                            .anyMatch(
                                    e ->
                                            e.getState() != null
                                                    && e.getState().getTerminated() != null);
            return containersFailed || podFailed;
        }
        return false;
    }

    public boolean isScheduled() {
        if (getInternalResource().getStatus() != null) {
            return getInternalResource().getStatus().getConditions().stream()
                    .anyMatch(
                            e ->
                                    Objects.equals(e.getType(), "PodScheduled")
                                            && Objects.equals(e.getStatus(), "True"));
        }
        return false;
    }

    public String getTerminatedDiagnostics() {
        final StringBuilder sb = new StringBuilder();
        sb.append("Pod terminated, container termination statuses: [");
        if (getInternalResource().getStatus() != null) {
            sb.append(
                    getInternalResource().getStatus().getContainerStatuses().stream()
                            .filter(
                                    containerStatus ->
                                            containerStatus.getState() != null
                                                    && containerStatus.getState().getTerminated()
                                                            != null)
                            .map(
                                    (containerStatus) -> {
                                        final ContainerStateTerminated containerStateTerminated =
                                                containerStatus.getState().getTerminated();
                                        return String.format(
                                                "%s(exitCode=%d, reason=%s, message=%s)",
                                                containerStatus.getName(),
                                                containerStateTerminated.getExitCode(),
                                                containerStateTerminated.getReason(),
                                                containerStateTerminated.getMessage());
                                    })
                            .collect(Collectors.joining(",")));
        }
        sb.append("]");
        if (PodPhase.Failed.name().equals(getInternalResource().getStatus().getPhase())) {
            sb.append(
                    String.format(
                            ", pod status: %s(reason=%s, message=%s)",
                            getInternalResource().getStatus().getPhase(),
                            getInternalResource().getStatus().getReason(),
                            getInternalResource().getStatus().getMessage()));
        }
        return sb.toString();
    }

    public long getIndex() throws ResourceManagerException {
        Matcher matcher = TASK_MANAGER_POD_PATTERN.matcher(getName());
        if (matcher.find()) {
            return Long.parseLong(matcher.group(2));
        } else {
            throw new ResourceManagerException(
                    "Error to parse KubernetesWorkerNode index from " + getName() + ".");
        }
    }

    /** The phase of a Pod, high-level summary of where the Pod is in its lifecycle. */
    @VisibleForTesting
    enum PodPhase {
        Pending,
        Running,
        Succeeded,
        Failed,
        Unknown
    }
}
