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

import java.util.Objects;

/** Base dimension for flink process,convert to json string by CamelCase. */
public class BaseDimension {
    private String appName;
    private String appId;
    private String queue;
    private String cluster;
    private String containerId;
    private String hostname;

    public BaseDimension() {}

    public BaseDimension(BaseDimension baseDimension) {
        this.appName = baseDimension.getAppName();
        this.appId = baseDimension.getAppId();
        this.queue = baseDimension.getQueue();
        this.cluster = baseDimension.getCluster();
        this.containerId = baseDimension.getContainerId();
        this.hostname = baseDimension.getHostname();
    }

    public String getAppName() {
        return appName;
    }

    public void setAppName(String appName) {
        this.appName = appName;
    }

    public String getAppId() {
        return appId;
    }

    public void setAppId(String appId) {
        this.appId = appId;
    }

    public String getQueue() {
        return queue;
    }

    public void setQueue(String queue) {
        this.queue = queue;
    }

    public String getCluster() {
        return cluster;
    }

    public void setCluster(String cluster) {
        this.cluster = cluster;
    }

    public String getContainerId() {
        return containerId;
    }

    public void setContainerId(String containerId) {
        this.containerId = containerId;
    }

    public String getHostname() {
        return hostname;
    }

    public void setHostname(String hostname) {
        this.hostname = hostname;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BaseDimension that = (BaseDimension) o;
        return Objects.equals(appName, that.appName)
                && Objects.equals(appId, that.appId)
                && Objects.equals(queue, that.queue)
                && Objects.equals(cluster, that.cluster)
                && Objects.equals(containerId, that.containerId)
                && Objects.equals(hostname, that.hostname);
    }

    @Override
    public int hashCode() {
        return Objects.hash(appName, appId, queue, cluster, containerId, hostname);
    }

    @Override
    public String toString() {
        return "BaseDimension{"
                + "appName='"
                + appName
                + '\''
                + ", appId='"
                + appId
                + '\''
                + ", queue='"
                + queue
                + '\''
                + ", cluster='"
                + cluster
                + '\''
                + ", containerId='"
                + containerId
                + '\''
                + ", hostname='"
                + hostname
                + '\''
                + '}';
    }
}
