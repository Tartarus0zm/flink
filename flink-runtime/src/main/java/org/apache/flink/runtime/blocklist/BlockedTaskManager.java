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

package org.apache.flink.runtime.blocklist;

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.runtime.clusterframework.types.ResourceID;

import java.io.Serializable;
import java.util.Objects;

/** This class represents a blocked taskmanager record. */
public class BlockedTaskManager implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String nodeId;

    private final ResourceID resourceId;

    private final String cause;

    private long endTimestamp;

    private BlocklistContext.BlockedType blockedType;

    private final boolean shouldUpdateBlocklist;

    private final boolean evictAware;

    @VisibleForTesting
    public BlockedTaskManager(
            String nodeId, ResourceID resourceId, String cause, long endTimestamp) {
        this(nodeId, resourceId, cause, endTimestamp, BlocklistContext.BlockedType.FORBID_ALLOCATE);
    }

    @VisibleForTesting
    public BlockedTaskManager(
            String nodeId,
            ResourceID resourceId,
            String cause,
            long endTimestamp,
            BlocklistContext.BlockedType blockedType) {
        this(nodeId, resourceId, cause, endTimestamp, blockedType, true, true);
    }

    public BlockedTaskManager(
            String nodeId,
            ResourceID resourceId,
            String cause,
            long endTimestamp,
            BlocklistContext.BlockedType blockedType,
            boolean shouldUpdateBlocklist,
            boolean evictAware) {
        this.nodeId = nodeId;
        this.resourceId = resourceId;
        this.cause = cause;
        this.endTimestamp = endTimestamp;
        this.shouldUpdateBlocklist = shouldUpdateBlocklist;
        this.evictAware = evictAware;
        this.blockedType = blockedType;
    }

    public String getNodeId() {
        return nodeId;
    }

    public ResourceID getResourceId() {
        return resourceId;
    }

    public String getCause() {
        return cause;
    }

    public long getEndTimestamp() {
        return endTimestamp;
    }

    public BlocklistContext.BlockedType getBlockedType() {
        return blockedType;
    }

    public void setBlockedType(BlocklistContext.BlockedType blockedType) {
        this.blockedType = blockedType;
    }

    public void setEndTimestamp(long endTimestamp) {
        this.endTimestamp = endTimestamp;
    }

    public boolean shouldUpdateBlocklist() {
        return shouldUpdateBlocklist;
    }

    public boolean isEvictAware() {
        return evictAware;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BlockedTaskManager that = (BlockedTaskManager) o;
        return endTimestamp == that.endTimestamp
                && shouldUpdateBlocklist == that.shouldUpdateBlocklist
                && evictAware == that.evictAware
                && Objects.equals(nodeId, that.nodeId)
                && Objects.equals(resourceId, that.resourceId)
                && Objects.equals(cause, that.cause)
                && blockedType == that.blockedType;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                nodeId,
                resourceId,
                cause,
                endTimestamp,
                blockedType,
                shouldUpdateBlocklist,
                evictAware);
    }

    @Override
    public String toString() {
        return "BlockedTaskManager{"
                + "nodeId='"
                + nodeId
                + '\''
                + ", resourceId="
                + resourceId
                + ", cause='"
                + cause
                + '\''
                + ", endTimestamp="
                + endTimestamp
                + ", blockedType="
                + blockedType
                + ", shouldUpdateBlocklist="
                + shouldUpdateBlocklist
                + ", evictAware="
                + evictAware
                + '}';
    }

    public String toStringWithoutCause() {
        return "BlockedTaskManager{"
                + "nodeId="
                + nodeId
                + ", resourceId="
                + resourceId
                + ", blockedType="
                + blockedType
                + ", endTimestamp="
                + endTimestamp
                + "}";
    }
}
