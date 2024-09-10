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

/** This class is TaskManagerJobDimension. */
public class TaskManagerJobDimension extends TaskManagerDimension {
    private String jobId;
    private String jobName;

    public TaskManagerJobDimension(
            Map<String, String> groupVariables, BaseDimension baseDimension) {
        super(groupVariables, baseDimension);
        this.jobId = groupVariables.get(ScopeFormat.SCOPE_JOB_ID);
        this.jobName = groupVariables.get(ScopeFormat.SCOPE_JOB_NAME);
    }

    public String getJobId() {
        return jobId;
    }

    public void setJobId(String jobId) {
        this.jobId = jobId;
    }

    public String getJobName() {
        return jobName;
    }

    public void setJobName(String jobName) {
        this.jobName = jobName;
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
        TaskManagerJobDimension that = (TaskManagerJobDimension) o;
        return Objects.equals(jobId, that.jobId) && Objects.equals(jobName, that.jobName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), jobId, jobName);
    }

    @Override
    public String toString() {
        return "TaskManagerJobDimension{"
                + "jobId='"
                + jobId
                + '\''
                + ", jobName='"
                + jobName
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
