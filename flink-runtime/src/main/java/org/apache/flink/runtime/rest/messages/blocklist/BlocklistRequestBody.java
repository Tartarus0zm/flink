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

package org.apache.flink.runtime.rest.messages.blocklist;

import org.apache.flink.runtime.blocklist.BlocklistContext;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.rest.messages.RequestBody;
import org.apache.flink.runtime.rest.messages.json.ResourceIDKeyDeserializer;
import org.apache.flink.runtime.rest.messages.json.ResourceIDKeySerializer;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.annotation.JsonSerialize;

import java.util.Map;
import java.util.Objects;

/** {@link RequestBody} to add the blocklist. */
public class BlocklistRequestBody implements RequestBody {

    private static final String FIELD_NAME_BLOCK_NODE_MAP = "blockedNodeMap";
    private static final String FIELD_NAME_BLOCKED_TASK_MANAGER_MAP = "blockedTaskManagerMap";

    @JsonProperty(FIELD_NAME_BLOCK_NODE_MAP)
    private final Map<String, BlocklistContext.BlockedType> blockNodeMap;

    @JsonProperty(FIELD_NAME_BLOCKED_TASK_MANAGER_MAP)
    @JsonSerialize(keyUsing = ResourceIDKeySerializer.class)
    private final Map<ResourceID, BlocklistContext.BlockedType> blockedTaskManagerMap;

    @JsonCreator
    public BlocklistRequestBody(
            @JsonProperty(FIELD_NAME_BLOCK_NODE_MAP)
                    Map<String, BlocklistContext.BlockedType> blockNodeMap,
            @JsonProperty(FIELD_NAME_BLOCKED_TASK_MANAGER_MAP)
                    @JsonDeserialize(keyUsing = ResourceIDKeyDeserializer.class)
                    Map<ResourceID, BlocklistContext.BlockedType> blockedTaskManagerMap) {
        this.blockNodeMap = blockNodeMap;
        this.blockedTaskManagerMap = blockedTaskManagerMap;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BlocklistRequestBody that = (BlocklistRequestBody) o;
        return Objects.equals(blockNodeMap, that.blockNodeMap)
                && Objects.equals(blockedTaskManagerMap, that.blockedTaskManagerMap);
    }

    @Override
    public int hashCode() {
        return Objects.hash(blockNodeMap, blockedTaskManagerMap);
    }

    @Override
    public String toString() {
        return "BlocklistRequestBody{"
                + "blockNodeMap="
                + blockNodeMap
                + ", blockedTaskManagerMap="
                + blockedTaskManagerMap
                + '}';
    }

    @JsonIgnore
    public Map<String, BlocklistContext.BlockedType> getBlockNodeMap() {
        return blockNodeMap;
    }

    @JsonIgnore
    public Map<ResourceID, BlocklistContext.BlockedType> getBlockedTaskManagerMap() {
        return blockedTaskManagerMap;
    }
}
