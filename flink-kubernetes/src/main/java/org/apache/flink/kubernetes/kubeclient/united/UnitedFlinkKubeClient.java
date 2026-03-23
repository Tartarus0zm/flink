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

package org.apache.flink.kubernetes.kubeclient.united;

import org.apache.flink.kubernetes.kubeclient.resources.KubernetesTaskGroup;

import vo.io.kwai.batch.v1alpha1.UnitedJob;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * The client to talk with united kubernetes cluster. The interfaces will be called both in Client
 * and ResourceManager.
 */
public interface UnitedFlinkKubeClient {

    /**
     * Create or patch a TaskGroup. If the TaskGroup does not exist on the server (isFromServer=
     * false), it is created with all fields. If it already exists (isFromServer=true), the caller
     * must supply a minimal patch object and this method performs a JSON Merge Patch so that only
     * the supplied fields are updated.
     *
     * @param taskGroup TaskManager group (new or minimal patch object)
     * @return Return the future of create-or-patch operation
     */
    CompletableFuture<Void> createOrPatchTaskGroup(KubernetesTaskGroup taskGroup);

    /**
     * Get the TaskGroup by its name.
     *
     * @param taskGroupName the name of TaskGroup
     * @return Return the TaskGroup got.
     */
    Optional<KubernetesTaskGroup> getTaskGroup(String taskGroupName);

    /**
     * Delete the TaskGroup by its name.
     *
     * @param taskGroupName the name of TaskGroup
     * @return Return the TaskGroup delete future.
     */
    CompletableFuture<Void> deleteTaskGroup(String taskGroupName);

    /**
     * Get the UnitedJob.
     *
     * @return Return the JobSchedulePolicy of application
     */
    Optional<UnitedJob> getUnitedJob();

    /**
     * List the taskGroups with specified labels.
     *
     * @param labels labels to filter the pods
     * @return pod list
     */
    List<KubernetesTaskGroup> getTaskGroupsWithLabels(Map<String, String> labels);

    /**
     * Add labels to united-job.
     *
     * @param labels label to add
     * @return Return the add label future
     */
    CompletableFuture<Void> addLabelsToUnitedJob(Map<String, String> labels);
}
