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

/** Base dimension for flink operator. */
public class OperatorDimension extends TaskDimension {
    private String operatorName;
    private String operatorId;

    public OperatorDimension(Map<String, String> groupVariables, BaseDimension baseDimension) {
        super(groupVariables, baseDimension);
        this.operatorId = groupVariables.get(ScopeFormat.SCOPE_OPERATOR_ID);
        this.operatorName = groupVariables.get(ScopeFormat.SCOPE_OPERATOR_NAME);
    }

    public String getOperatorName() {
        return operatorName;
    }

    public void setOperatorName(String operatorName) {
        this.operatorName = operatorName;
    }

    public String getOperatorId() {
        return operatorId;
    }

    public void setOperatorId(String operatorId) {
        this.operatorId = operatorId;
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
        OperatorDimension that = (OperatorDimension) o;
        return Objects.equals(operatorName, that.operatorName)
                && Objects.equals(operatorId, that.operatorId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), operatorName, operatorId);
    }

    @Override
    public String toString() {
        return "OperatorDimension{"
                + "operatorName='"
                + operatorName
                + '\''
                + ", operatorId='"
                + operatorId
                + '\''
                + "taskName='"
                + getTaskName()
                + '\''
                + ", taskId='"
                + getTaskId()
                + '\''
                + ", subtaskIndex='"
                + getSubtaskIndex()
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
