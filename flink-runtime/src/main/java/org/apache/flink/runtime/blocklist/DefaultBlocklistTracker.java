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
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.BlocklistOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.clusterframework.types.ResourceID;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** Default implementation of {@link BlocklistTracker}. */
public class DefaultBlocklistTracker implements BlocklistTracker {
    private final Map<String, BlockedNode> blockedNodes = new HashMap<>();

    private final Map<ResourceID, BlockedTaskManager> blockedTaskManagers = new HashMap<>();

    /** The report times of blocked taskmanager per node. */
    private final Map<String, Integer> taskManagerReportTimesOnNode = new HashMap<>();

    /**
     * This field represents the blacklist status of TaskManagers. Key represents the ID identifier,
     * value.f0 represents the number of blacklists, and value.f1 represents the time of
     * blacklisting.
     */
    private final Map<ResourceID, Tuple2<Integer, Long>> taskManagerReportStatus = new HashMap<>();

    private final long minMergeInterval;

    private final long timeoutOfEvicted;

    private final long taskManagerEvictAdditionalTimeout;

    private final int nodeForbidRequestThreshold;
    private final int nodeEvictThreshold;

    private final int taskManagerEvictThreshold;

    private int nodeForbidRequestRecordNumber = 0;

    private final int nodeForbidRequestRecordMaxNumber;

    private final int taskManagerEvictMaxNumber;

    private int taskManagerEvictNumber = 0;

    @VisibleForTesting
    public DefaultBlocklistTracker() {
        this(new Configuration().set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ZERO));
    }

    public DefaultBlocklistTracker(Configuration configuration) {
        this.minMergeInterval =
                configuration.get(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL).toMillis();
        this.timeoutOfEvicted = configuration.get(BlocklistOptions.NODE_EVICT_TIMEOUT).toMillis();
        this.taskManagerEvictAdditionalTimeout =
                configuration.get(BlocklistOptions.TASKMANAGER_EVICT_ADDITIONAL_TIMEOUT).toMillis();
        this.nodeForbidRequestThreshold =
                configuration.get(BlocklistOptions.NODE_FORBID_REQUEST_THRESHOLD);
        this.nodeEvictThreshold = configuration.get(BlocklistOptions.NODE_EVICT_THRESHOLD);
        this.taskManagerEvictThreshold =
                configuration.get(BlocklistOptions.TASKMANAGER_EVICT_THRESHOLD);
        this.nodeForbidRequestRecordMaxNumber =
                configuration.get(BlocklistOptions.NODE_FORBID_REQUEST_MAX_NUMBER);
        this.taskManagerEvictMaxNumber =
                configuration.get(BlocklistOptions.TASKMANAGER_EVICT_MAX_NUMBER);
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
        if (BlockedNode.UNKNOWN_NODE.equals(nodeId)) {
            return AddStatus.NONE;
        }

        final BlockedNode existingNode = blockedNodes.get(nodeId);
        if (existingNode == null) {
            if (nodeNumberReachMax(newNode.getBlockedType(), null)) {
                newNode.setBlockedType(BlocklistContext.BlockedType.PENDING);
            }
            blockedNodes.put(nodeId, newNode);
            recordNodesNumber(newNode.getBlockedType());
            return AddStatus.ADDED;
        } else {
            BlockedNode merged =
                    (newNode.getEndTimestamp() >= existingNode.getEndTimestamp() + minMergeInterval
                                    || newNode.getBlockedType().getPriority()
                                            < existingNode.getBlockedType().getPriority())
                            ? newNode
                            : existingNode;
            if (!merged.equals(existingNode)) {
                if (merged.getEndTimestamp() < existingNode.getEndTimestamp()) {
                    merged.setEndTimestamp(existingNode.getEndTimestamp());
                }

                if (merged.getBlockedType().getPriority()
                                > existingNode.getBlockedType().getPriority()
                        || nodeNumberReachMax(
                                merged.getBlockedType(), existingNode.getBlockedType())) {
                    merged.setBlockedType(existingNode.getBlockedType());
                }

                blockedNodes.put(nodeId, merged);
                if (isNeedRecord(existingNode.getBlockedType())
                        != isNeedRecord(merged.getBlockedType())) {
                    releaseNodesNumber(existingNode.getBlockedType());
                    recordNodesNumber(merged.getBlockedType());
                }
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
                (newTaskManager.getEndTimestamp()
                                        >= blockedTaskManager.getEndTimestamp() + minMergeInterval
                                || newTaskManager.getBlockedType().getPriority()
                                        < blockedTaskManager.getBlockedType().getPriority())
                        ? newTaskManager
                        : blockedTaskManager;
        if (!mergedTaskManager.equals(blockedTaskManager)) {
            blockedTaskManagers.put(resourceId, mergedTaskManager);
            return AddStatus.MERGED;
        }
        return AddStatus.NONE;
    }

    private boolean nodeNumberReachMax(
            BlocklistContext.BlockedType newType, BlocklistContext.BlockedType oldType) {
        return !isNeedRecord(oldType)
                && (isNeedRecord(newType)
                        && nodeForbidRequestRecordNumber >= nodeForbidRequestRecordMaxNumber);
    }

    private boolean isNeedRecord(BlocklistContext.BlockedType type) {
        return type == BlocklistContext.BlockedType.FORBID_REQUEST
                || type == BlocklistContext.BlockedType.EVICT;
    }

    @Override
    public BlockedNodeAdditionResult addNewBlockedNodes(Collection<BlockedNode> newNodes) {
        checkNotNull(newNodes);

        final Map<String, BlockedNode> newlyAddedNodes = new HashMap<>();
        final Map<String, BlockedNode> mergedNodes = new HashMap<>();
        final Map<String, BlockedNode> evictedNodes = new HashMap<>();
        for (BlockedNode node : newNodes) {
            String nodeId = node.getNodeId();
            BlockedNode existedNode = blockedNodes.get(nodeId);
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

            if (status != AddStatus.NONE) {
                if (needEvict(
                        node.getBlockedType(),
                        existedNode == null ? null : existedNode.getBlockedType())) {
                    evictedNodes.put(nodeId, node);
                }

                calibrateReportTimesOfNode(node);
            }
        }
        return new BlockedNodeAdditionResult(
                newlyAddedNodes.values(), mergedNodes.values(), evictedNodes.values());
    }

    private static boolean needEvict(
            BlocklistContext.BlockedType newType, BlocklistContext.BlockedType oldType) {
        return BlocklistContext.BlockedType.isEvictResource(newType)
                && (oldType == null || !BlocklistContext.BlockedType.isEvictResource(oldType));
    }

    @Override
    public BlockedTaskManagerAdditionResult addNewBlockedTaskManagers(
            Collection<BlockedTaskManager> newTaskManagers) {
        checkNotNull(newTaskManagers);

        final Map<ResourceID, BlockedTaskManager> newlyTaskManagers = new HashMap<>();
        final Map<ResourceID, BlockedTaskManager> mergedTaskManagers = new HashMap<>();
        final Map<ResourceID, BlockedTaskManager> evictedTaskManagers = new HashMap<>();
        final Map<String, BlockedNode> evictedNodes = new HashMap<>();
        for (BlockedTaskManager taskManager : newTaskManagers) {
            ResourceID resourceId = taskManager.getResourceId();
            BlockedTaskManager existedTaskManager = blockedTaskManagers.get(resourceId);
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

            if (status != AddStatus.NONE) {
                processNewBlockedTaskManager(taskManager)
                        .ifPresent(
                                blockedNode ->
                                        evictedNodes.put(blockedNode.getNodeId(), blockedNode));

                if (taskManager.isEvictAware()
                        && needEvict(
                                taskManager.getBlockedType(),
                                existedTaskManager == null
                                        ? null
                                        : existedTaskManager.getBlockedType())) {
                    // Extend timeout for evicted task manager
                    taskManager.setEndTimestamp(
                            taskManager.getEndTimestamp() + taskManagerEvictAdditionalTimeout);
                    evictedTaskManagers.put(resourceId, taskManager);
                }
            }
        }
        return new BlockedTaskManagerAdditionResult(
                newlyTaskManagers.values(),
                mergedTaskManagers.values(),
                evictedTaskManagers.values(),
                evictedNodes.values());
    }

    // Calibrate report times of node, eg: calibrate report times of node blocked by rest api for
    // it's blocked type assigned by user
    private void calibrateReportTimesOfNode(BlockedNode blockedNode) {
        int reportTimes = taskManagerReportTimesOnNode.getOrDefault(blockedNode.getNodeId(), 0);
        int threshold = getReportThresholdOfNode(blockedNode.getBlockedType());
        if (reportTimes < threshold) {
            taskManagerReportTimesOnNode.put(blockedNode.getNodeId(), threshold);
        }
    }

    private Optional<BlockedNode> processNewBlockedTaskManager(
            BlockedTaskManager blockedTaskManager) {
        if (!blockedTaskManager.shouldUpdateBlocklist()) {
            return Optional.empty();
        }

        Tuple2<Integer, Long> tmReportStatus =
                taskManagerReportStatus.getOrDefault(
                        blockedTaskManager.getResourceId(), Tuple2.of(0, 0L));
        // Ignore report blocked taskmanagers in the min interval.
        if (blockedTaskManager.getEndTimestamp() < tmReportStatus.f1 + minMergeInterval) {
            return Optional.empty();
        }
        int tmReportTimes = tmReportStatus.f0 + 1;
        taskManagerReportStatus.put(
                blockedTaskManager.getResourceId(),
                Tuple2.of(tmReportTimes, blockedTaskManager.getEndTimestamp()));

        if (blockedTaskManager.getBlockedType() == BlocklistContext.BlockedType.EVICT
                || tmReportTimes >= taskManagerEvictThreshold) {
            if (blockedTaskManager.isEvictAware()
                    && taskManagerEvictNumber < taskManagerEvictMaxNumber) {
                taskManagerEvictNumber++;
                blockedTaskManager.setBlockedType(BlocklistContext.BlockedType.EVICT);
            } else if (blockedTaskManager.getBlockedType() == BlocklistContext.BlockedType.EVICT) {
                // If reach max evict number, should roll back blocked type to pending
                blockedTaskManager.setBlockedType(BlocklistContext.BlockedType.PENDING);
            }
        }

        int nodeReportTimes =
                taskManagerReportTimesOnNode.getOrDefault(blockedTaskManager.getNodeId(), 0);
        BlockedNode existedNode = blockedNodes.get(blockedTaskManager.getNodeId());
        if (tmReportTimes == 1
                && (existedNode == null
                        || blockedTaskManager.getEndTimestamp()
                                >= existedNode.getEndTimestamp() + minMergeInterval)) {
            nodeReportTimes++;
        }
        taskManagerReportTimesOnNode.put(blockedTaskManager.getNodeId(), nodeReportTimes);
        BlockedNode blockedNode =
                new BlockedNode(
                        blockedTaskManager.getNodeId(),
                        blockedTaskManager.getCause(),
                        blockedTaskManager.getEndTimestamp(),
                        BlocklistContext.BlockedType.PENDING);

        if (nodeReportTimes >= getReportThresholdOfNode(BlocklistContext.BlockedType.EVICT)) {
            blockedNode.setBlockedType(BlocklistContext.BlockedType.EVICT);
            blockedNode.setEndTimestamp(blockedTaskManager.getEndTimestamp() + timeoutOfEvicted);
        } else if (nodeReportTimes
                >= getReportThresholdOfNode(BlocklistContext.BlockedType.FORBID_REQUEST)) {
            blockedNode.setBlockedType(BlocklistContext.BlockedType.FORBID_REQUEST);
        }

        return tryAddOrMerge(blockedNode) != AddStatus.NONE
                        && needEvict(
                                blockedNode.getBlockedType(),
                                existedNode == null ? null : existedNode.getBlockedType())
                ? Optional.of(blockedNode)
                : Optional.empty();
    }

    private void recordNodesNumber(BlocklistContext.BlockedType type) {
        if (isNeedRecord(type)
                && nodeForbidRequestRecordNumber < nodeForbidRequestRecordMaxNumber) {
            nodeForbidRequestRecordNumber++;
        }
    }

    private void releaseNodesNumber(BlocklistContext.BlockedType type) {
        if (isNeedRecord(type) && nodeForbidRequestRecordNumber > 0) {
            nodeForbidRequestRecordNumber--;
        }
    }

    int getNodesNumberByType(BlocklistContext.BlockedType type) {
        if (isNeedRecord(type)) {
            return nodeForbidRequestRecordNumber;
        }
        return -1;
    }

    private int getReportThresholdOfNode(BlocklistContext.BlockedType blockedType) {
        int result;
        switch (blockedType) {
            case PENDING:
                result = 1;
                break;
            case FORBID_REQUEST:
            case FORBID_ALLOCATE:
                result = nodeForbidRequestThreshold;
                break;
            case EVICT:
                result = nodeEvictThreshold;
                break;
            default:
                throw new IllegalStateException("Unknown blocked type of node " + blockedType);
        }

        return result;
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
                taskManagerReportTimesOnNode.remove(blockedNode.getNodeId());
                releaseNodesNumber(blockedNode.getBlockedType());
            }
        }
        return removedNodes;
    }

    @Override
    public int getReportTimesOfNode(String nodeId) {
        return taskManagerReportTimesOnNode.getOrDefault(nodeId, 0);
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
                taskManagerReportStatus.remove(blockedTaskManager.getResourceId());

                if (blockedTaskManager.getBlockedType() == BlocklistContext.BlockedType.EVICT
                        && taskManagerEvictNumber > 0) {
                    taskManagerEvictNumber--;
                }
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
