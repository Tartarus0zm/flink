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

/** This class is TaskManager Dimension. */
public class TaskManagerDimension extends BaseDimension {
    private String host;
    private String tmId;
    private String role;

    public TaskManagerDimension(Map<String, String> groupVariables, BaseDimension baseDimension) {
        super(baseDimension);
        this.host = groupVariables.get(ScopeFormat.SCOPE_HOST);
        this.tmId = groupVariables.get(ScopeFormat.SCOPE_TASKMANAGER_ID);
        this.role = "taskmanager";
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public String getTmId() {
        return tmId;
    }

    public void setTmId(String tmId) {
        this.tmId = tmId;
    }

    public String getRole() {
        return role;
    }

    public void setRole(String role) {
        this.role = role;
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
        TaskManagerDimension that = (TaskManagerDimension) o;
        return Objects.equals(host, that.host)
                && Objects.equals(tmId, that.tmId)
                && Objects.equals(role, that.role);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), host, tmId, role);
    }

    @Override
    public String toString() {
        return "TaskManagerDimension{"
                + "host='"
                + host
                + '\''
                + ", tmId='"
                + tmId
                + '\''
                + ", role='"
                + role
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
                + '}';
    }
}
