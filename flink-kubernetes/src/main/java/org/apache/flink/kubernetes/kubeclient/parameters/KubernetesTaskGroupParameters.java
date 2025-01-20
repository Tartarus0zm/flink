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

package org.apache.flink.kubernetes.kubeclient.parameters;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.kubernetes.configuration.KubernetesConfigOptions;
import org.apache.flink.kubernetes.utils.KubernetesUtils;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * A utility class helps parse, verify, and manage the Kubernetes side parameters that are used for
 * constructing the {@link vo.io.kwai.batch.v1alpha1.TaskGroup}.
 */
public class KubernetesTaskGroupParameters extends AbstractKubernetesParameters {
    private final String taskGroupName;

    private final List<String> taskGroupIndexNumbers;

    private final KubernetesTaskManagerParameters taskManagerParameters;

    public KubernetesTaskGroupParameters(
            Configuration flinkConfig,
            String taskGroupName,
            List<String> taskGroupIndexNumbers,
            KubernetesTaskManagerParameters taskManagerParameters) {
        super(flinkConfig);
        this.taskGroupName = checkNotNull(taskGroupName);
        this.taskGroupIndexNumbers = checkNotNull(taskGroupIndexNumbers);
        this.taskManagerParameters = checkNotNull(taskManagerParameters);
    }

    @Override
    public Map<String, String> getLabels() {
        final Map<String, String> labels = new HashMap<>();
        labels.putAll(
                flinkConfig
                        .getOptional(KubernetesConfigOptions.TASK_GROUP_LABELS)
                        .orElse(
                                flinkConfig
                                        .getOptional(KubernetesConfigOptions.TASK_MANAGER_LABELS)
                                        .orElse(Collections.emptyMap())));
        labels.putAll(getSelectors());
        return Collections.unmodifiableMap(labels);
    }

    public Map<String, String> getSelectors() {
        return KubernetesUtils.getTaskManagerSelectors(getClusterId());
    }

    @Override
    public Map<String, String> getNodeSelector() {
        return Collections.emptyMap();
    }

    @Override
    public Map<String, String> getEnvironments() {
        return Collections.emptyMap();
    }

    @Override
    public Map<String, String> getAnnotations() {
        return flinkConfig
                .getOptional(KubernetesConfigOptions.TASK_GROUP_ANNOTATIONS)
                .orElse(
                        flinkConfig
                                .getOptional(KubernetesConfigOptions.TASK_MANAGER_ANNOTATIONS)
                                .orElse(Collections.emptyMap()));
    }

    @Override
    public List<Map<String, String>> getTolerations() {
        return Collections.emptyList();
    }

    public String getTaskGroupName() {
        return taskGroupName;
    }

    public List<String> getTaskGroupIndexNumbers() {
        return taskGroupIndexNumbers;
    }

    public KubernetesTaskManagerParameters getTaskManagerParameters() {
        return taskManagerParameters;
    }
}
