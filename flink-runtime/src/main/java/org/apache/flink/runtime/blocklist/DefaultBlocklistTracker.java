/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** Default implementation of {@link BlocklistTracker}. */
public class DefaultBlocklistTracker implements BlocklistTracker {
    private final Map<String, BlockedNode> blockedNodes = new HashMap<>();

    private final Map<ResourceID, BlockedTaskManager> blockedTaskManagers = new HashMap<>();

    private final long minMergeInterval;

    @VisibleForTesting
    public DefaultBlocklistTracker() {
        this(0L);
    }

    public DefaultBlocklistTracker(long minMergeInterval) {
        this.minMergeInterval = minMergeInterval;
    }

    /**
     * Try to add a new blocked node record. If the node (identified by node id) already exists, the
     * newly added one will be merged with the existing one.
     *
     * @param newNode the new blocked node record
     * @return the add status
     */
    private AddStatus tryAddOrMerge(BlockedNode newNode) {
        checkNotNull(newNode);
        final String nodeId = newNode.getNodeId();
        final BlockedNode existingNode = blockedNodes.get(nodeId);

        if (existingNode == null) {
            blockedNodes.put(nodeId, newNode);
            return AddStatus.ADDED;
        } else {
            BlockedNode merged =
                    newNode.getEndTimestamp() >= existingNode.getEndTimestamp() + minMergeInterval
                            ? newNode
                            : existingNode;
            if (!merged.equals(existingNode)) {
                blockedNodes.put(nodeId, merged);
                return AddStatus.MERGED;
            }
            return AddStatus.NONE;
        }
    }

    /**
     * Try to add a new blocked task manager record. Do nothing if the node (identified by node id)
     * already exists.
     *
     * @param newTaskManager the new blocked node record
     * @return the add status
     */
    private AddStatus tryAddOrMergeTaskManager(BlockedTaskManager newTaskManager) {
        checkNotNull(newTaskManager);
        ResourceID resourceId = newTaskManager.getResourceId();
        BlockedTaskManager blockedTaskManager = blockedTaskManagers.get(resourceId);

        if (blockedTaskManager == null) {
            blockedTaskManagers.put(resourceId, newTaskManager);
            return AddStatus.ADDED;
        }

        BlockedTaskManager mergedTaskManager =
                newTaskManager.getEndTimestamp()
                                >= blockedTaskManager.getEndTimestamp() + minMergeInterval
                        ? newTaskManager
                        : blockedTaskManager;
        if (!mergedTaskManager.equals(blockedTaskManager)) {
            blockedTaskManagers.put(resourceId, mergedTaskManager);
            return AddStatus.MERGED;
        }
        return AddStatus.NONE;
    }

    @Override
    public BlockedNodeAdditionResult addNewBlockedNodes(Collection<BlockedNode> newNodes) {
        checkNotNull(newNodes);

        final Map<String, BlockedNode> newlyAddedNodes = new HashMap<>();
        final Map<String, BlockedNode> mergedNodes = new HashMap<>();
        final Map<String, BlockedNode> evictedNodes = new HashMap<>();
        for (BlockedNode node : newNodes) {
            String nodeId = node.getNodeId();
            AddStatus status = tryAddOrMerge(node);
            switch (status) {
                case ADDED:
                    newlyAddedNodes.put(nodeId, blockedNodes.get(nodeId));
                    break;
                case MERGED:
                    mergedNodes.put(nodeId, blockedNodes.get(nodeId));
                    break;
                case NONE:
                    break;
                default:
                    throw new IllegalStateException(
                            "Add or merge status " + status + " is not supported.");
            }

            if (status != AddStatus.NONE
                    && node.getBlockedType() == BlocklistContext.BlockedType.EVICT) {
                evictedNodes.put(nodeId, node);
            }
        }
        return new BlockedNodeAdditionResult(
                newlyAddedNodes.values(), mergedNodes.values(), evictedNodes.values());
    }

    @Override
    public BlockedTaskManagerAdditionResult addNewBlockedTaskManagers(
            Collection<BlockedTaskManager> newTaskManagers) {
        checkNotNull(newTaskManagers);

        final Map<ResourceID, BlockedTaskManager> newlyTaskManagers = new HashMap<>();
        final Map<ResourceID, BlockedTaskManager> mergedTaskManagers = new HashMap<>();
        final Map<ResourceID, BlockedTaskManager> evictedTaskManagers = new HashMap<>();
        for (BlockedTaskManager taskManager : newTaskManagers) {
            ResourceID resourceId = taskManager.getResourceId();
            AddStatus status = tryAddOrMergeTaskManager(taskManager);
            switch (status) {
                case ADDED:
                    newlyTaskManagers.put(resourceId, taskManager);
                    break;
                case MERGED:
                    mergedTaskManagers.put(resourceId, taskManager);
                    break;
                case NONE:
                    break;
                default:
                    throw new IllegalStateException(
                            "Add or merge status " + status + " is not supported.");
            }

            if (status != AddStatus.NONE
                    && taskManager.getBlockedType() == BlocklistContext.BlockedType.EVICT) {
                evictedTaskManagers.put(resourceId, taskManager);
            }
        }
        return new BlockedTaskManagerAdditionResult(
                newlyTaskManagers.values(),
                mergedTaskManagers.values(),
                evictedTaskManagers.values());
    }

    @Override
    public boolean isBlockedRequestNode(String nodeId) {
        checkNotNull(nodeId);
        return blockedNodes.containsKey(nodeId)
                && BlocklistContext.BlockedType.isForbidRequestResource(
                        blockedNodes.get(nodeId).getBlockedType());
    }

    @Override
    public boolean isBlockedAllocateNode(String nodeId) {
        return blockedNodes.containsKey(checkNotNull(nodeId))
                && BlocklistContext.BlockedType.isForbidAllocateResource(
                        blockedNodes.get(nodeId).getBlockedType());
    }

    @Override
    public boolean isBlockedTaskManager(ResourceID taskManagerId) {
        checkNotNull(taskManagerId);
        return blockedTaskManagers.containsKey(taskManagerId)
                && BlocklistContext.BlockedType.isForbidAllocateResource(
                        blockedTaskManagers.get(taskManagerId).getBlockedType());
    }

    @Override
    public Set<String> getAllBlockedNodeIds() {
        return Collections.unmodifiableSet(blockedNodes.keySet());
    }

    @Override
    public Set<ResourceID> getAllBlockedTaskManagerResourceIds() {
        return Collections.unmodifiableSet(blockedTaskManagers.keySet());
    }

    @Override
    public Collection<BlockedTaskManager> getAllBlockedTaskManagers() {
        return Collections.unmodifiableCollection(blockedTaskManagers.values());
    }

    @Override
    public Collection<BlockedNode> getAllBlockedNodes() {
        return Collections.unmodifiableCollection(blockedNodes.values());
    }

    @Override
    public Collection<BlockedNode> removeTimeoutNodes(long currentTimestamp) {
        Collection<BlockedNode> removedNodes = new ArrayList<>();
        final Iterator<BlockedNode> blockedNodeIterator = blockedNodes.values().iterator();
        while (blockedNodeIterator.hasNext()) {
            BlockedNode blockedNode = blockedNodeIterator.next();
            if (currentTimestamp >= blockedNode.getEndTimestamp()) {
                removedNodes.add(blockedNode);
                blockedNodeIterator.remove();
            }
        }
        return removedNodes;
    }

    @Override
    public Collection<BlockedTaskManager> removeTimeoutTaskManagers(long currentTimeMillis) {
        Collection<BlockedTaskManager> removedTaskManagers = new ArrayList<>();
        final Iterator<BlockedTaskManager> blockedTaskManagerIterator =
                blockedTaskManagers.values().iterator();
        while (blockedTaskManagerIterator.hasNext()) {
            BlockedTaskManager blockedTaskManager = blockedTaskManagerIterator.next();
            if (currentTimeMillis >= blockedTaskManager.getEndTimestamp()) {
                removedTaskManagers.add(blockedTaskManager);
                blockedTaskManagerIterator.remove();
            }
        }
        return removedTaskManagers;
    }

    private enum AddStatus {
        ADDED,
        MERGED,
        NONE
    }
}
