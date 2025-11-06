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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.instance.InstanceID;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Logical task manager used for arranging {@link ExecutionSlotSharingGroup}s based on {@link
 * LocalInputPreferredSlotSharingStrategy} in advance.
 */
public class LogicalTaskManagerDeployment {
    // The real task manager corresponding to the logical task manager.
    private ResourceID taskManagerId;

    private final Set<ExecutionSlotSharingGroup> executionSlotSharingGroups;

    private final InstanceID logicalInstanceID;

    public LogicalTaskManagerDeployment() {
        this.executionSlotSharingGroups = new HashSet<>();
        this.logicalInstanceID = new InstanceID();
    }

    public void addEssg(ExecutionSlotSharingGroup executionSlotSharingGroup) {
        executionSlotSharingGroups.add(executionSlotSharingGroup);
    }

    public int getSize() {
        return executionSlotSharingGroups.size();
    }

    public ResourceID getTaskManagerId() {
        return taskManagerId;
    }

    public void setTaskManagerId(ResourceID taskManagerId) {
        this.taskManagerId = taskManagerId;
    }

    public Set<ExecutionSlotSharingGroup> getExecutionSlotSharingGroups() {
        return executionSlotSharingGroups;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LogicalTaskManagerDeployment that = (LogicalTaskManagerDeployment) o;
        return Objects.equals(logicalInstanceID, that.logicalInstanceID);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(logicalInstanceID);
    }

    @Override
    public String toString() {
        return "LogicalTaskManagerDeployment{"
                + "taskManagerId="
                + taskManagerId
                + ", executionSlotSharingGroups="
                + executionSlotSharingGroups
                + '}';
    }
}
