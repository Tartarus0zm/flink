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

    private final long endTimestamp;

    private BlocklistContext.BlockedType blockedType;

    private final boolean shouldUpdateBlocklist;

    @VisibleForTesting
    public BlockedTaskManager(
            String nodeId, ResourceID resourceId, String cause, long endTimestamp) {
        this(nodeId, resourceId, cause, endTimestamp, BlocklistContext.BlockedType.FORBID_ALLOCATE);
    }

    public BlockedTaskManager(
            String nodeId,
            ResourceID resourceId,
            String cause,
            long endTimestamp,
            BlocklistContext.BlockedType blockedType) {
        this(nodeId, resourceId, cause, endTimestamp, blockedType, true);
    }

    public BlockedTaskManager(
            String nodeId,
            ResourceID resourceId,
            String cause,
            long endTimestamp,
            BlocklistContext.BlockedType blockedType,
            boolean shouldUpdateBlocklist) {
        this.nodeId = nodeId;
        this.resourceId = resourceId;
        this.cause = cause;
        this.endTimestamp = endTimestamp;
        this.blockedType = blockedType;
        this.shouldUpdateBlocklist = shouldUpdateBlocklist;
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

    public boolean shouldUpdateBlocklist() {
        return shouldUpdateBlocklist;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        } else if (obj instanceof BlockedTaskManager) {
            BlockedTaskManager other = (BlockedTaskManager) obj;
            return nodeId.equals(other.nodeId)
                    && resourceId.equals(other.resourceId)
                    && cause.equals(other.cause)
                    && endTimestamp == other.endTimestamp
                    && blockedType == other.blockedType;
        } else {
            return false;
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(nodeId, resourceId, cause, endTimestamp, blockedType);
    }

    @Override
    public String toString() {
        return "BlockedTaskManager{"
                + "nodeId="
                + nodeId
                + ", resourceId="
                + resourceId
                + ", cause="
                + cause
                + ", endTimestamp="
                + endTimestamp
                + ", blockedType="
                + blockedType
                + "}";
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
