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

import java.io.Serializable;
import java.util.Objects;

/** This class represents a blocked node record. */
public class BlockedNode implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String UNKNOWN_NODE = "UNKNOWN";

    private final String nodeId;

    private final String cause;

    private long endTimestamp;

    private BlocklistContext.BlockedType blockedType;

    @VisibleForTesting
    public BlockedNode(String nodeId, String cause, long endTimestamp) {
        this(nodeId, cause, endTimestamp, BlocklistContext.BlockedType.FORBID_ALLOCATE);
    }

    public BlockedNode(
            String nodeId,
            String cause,
            long endTimestamp,
            BlocklistContext.BlockedType blockedType) {
        this.nodeId = nodeId;
        this.cause = cause;
        this.endTimestamp = endTimestamp;
        this.blockedType = blockedType;
    }

    public String getNodeId() {
        return nodeId;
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
        if (endTimestamp > this.endTimestamp) {
            this.endTimestamp = endTimestamp;
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        } else if (obj instanceof BlockedNode) {
            BlockedNode other = (BlockedNode) obj;
            return nodeId.equals(other.nodeId)
                    && cause.equals(other.cause)
                    && endTimestamp == other.endTimestamp
                    && blockedType == other.blockedType;
        } else {
            return false;
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(nodeId, cause, endTimestamp, blockedType);
    }

    @Override
    public String toString() {
        return "BlockedNode{"
                + "id:"
                + nodeId
                + ", cause:"
                + cause
                + ", endTimestamp:"
                + endTimestamp
                + ", blockedType:"
                + blockedType
                + "}";
    }

    public String toStringWithoutCause() {
        return "BlockedNode{"
                + "id:"
                + nodeId
                + ", blockedType:"
                + blockedType
                + ", endTimestamp:"
                + endTimestamp
                + "}";
    }
}
