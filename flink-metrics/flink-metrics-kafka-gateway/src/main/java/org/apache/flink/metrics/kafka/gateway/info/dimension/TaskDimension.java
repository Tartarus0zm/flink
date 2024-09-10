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

package org.apache.flink.metrics.kafka.gateway.info.dimension;

import org.apache.flink.runtime.metrics.scope.ScopeFormat;

import java.util.Map;
import java.util.Objects;

/** Base dimension for flink task. */
public class TaskDimension extends TaskManagerJobDimension {
    private String taskName;
    private String taskId;
    private String subtaskIndex;

    public TaskDimension(Map<String, String> groupVariables, BaseDimension baseDimension) {
        super(groupVariables, baseDimension);
        this.taskId = groupVariables.get(ScopeFormat.SCOPE_TASK_VERTEX_ID);
        this.taskName = groupVariables.get(ScopeFormat.SCOPE_TASK_NAME);
        this.subtaskIndex = groupVariables.get(ScopeFormat.SCOPE_TASK_SUBTASK_INDEX);
    }

    public String getTaskName() {
        return taskName;
    }

    public void setTaskName(String taskName) {
        this.taskName = taskName;
    }

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public String getSubtaskIndex() {
        return subtaskIndex;
    }

    public void setSubtaskIndex(String subtaskIndex) {
        this.subtaskIndex = subtaskIndex;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        TaskDimension that = (TaskDimension) o;
        return Objects.equals(taskName, that.taskName)
                && Objects.equals(taskId, that.taskId)
                && Objects.equals(subtaskIndex, that.subtaskIndex);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), taskName, taskId, subtaskIndex);
    }

    @Override
    public String toString() {
        return "TaskDimension{"
                + "taskName='"
                + taskName
                + '\''
                + ", taskId='"
                + taskId
                + '\''
                + ", subtaskIndex='"
                + subtaskIndex
                + '\''
                + ", jobId='"
                + getJobId()
                + '\''
                + ", jobName='"
                + getJobName()
                + '\''
                + ", appName='"
                + getAppName()
                + '\''
                + ", appId='"
                + getAppId()
                + '\''
                + ", queue='"
                + getQueue()
                + '\''
                + ", cluster='"
                + getCluster()
                + '\''
                + ", containerId='"
                + getContainerId()
                + '\''
                + ", hostname='"
                + getHostname()
                + '\''
                + ", role='"
                + getRole()
                + '\''
                + ", host='"
                + getHost()
                + '\''
                + ", tmId='"
                + getTmId()
                + '\''
                + '}';
    }
}
