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

import org.apache.flink.runtime.clusterframework.types.ResourceID;

import java.util.Collection;
import java.util.Set;

/** A tracker for blocklist. */
public interface BlocklistTracker {

    /**
     * Add new blocked node records. If a node (identified by node id) already exists, the newly
     * added one will be merged with the existing one.
     *
     * @param newNodes the new blocked node records
     * @return the addition result
     */
    BlockedNodeAdditionResult addNewBlockedNodes(Collection<BlockedNode> newNodes);

    /**
     * Add new blocked taskmanager records. If a node (identified by resource id) already exists,
     * the newly added one will be merged with the existing one.
     *
     * @param newTaskManagers the new blocked taskmanager records
     * @return the addition result
     */
    BlockedTaskManagerAdditionResult addNewBlockedTaskManagers(
            Collection<BlockedTaskManager> newTaskManagers);

    /**
     * Returns whether the given node is blocked to request resource on it.
     *
     * @param nodeId ID of the node to query
     * @return true if the given node is blocked to request resource on it, otherwise false
     */
    boolean isBlockedRequestNode(String nodeId);

    /**
     * Returns whether the given node is blocked to allocate resource on it.
     *
     * @param nodeId ID of the node to query
     * @return true if the given node is blocked to allocate resource on it, otherwise false
     */
    boolean isBlockedAllocateNode(String nodeId);

    /**
     * Returns whether the given taskmanager is blocked to allocate resource on it.
     *
     * @param taskManagerId ID of the task manager to query
     * @return true if the given task manager is blocked to allocate resource on it, otherwise false
     */
    boolean isBlockedTaskManager(ResourceID taskManagerId);

    /**
     * Get all blocked node ids.
     *
     * @return a set containing all blocked node ids
     */
    Set<String> getAllBlockedNodeIds();

    /**
     * Get all blocked nodes.
     *
     * @return a collection containing all blocked nodes
     */
    Collection<BlockedNode> getAllBlockedNodes();

    /**
     * Get all blocked taskmanager resource ids.
     *
     * @return a set containing all blocked taskmanager resource ids
     */
    Set<ResourceID> getAllBlockedTaskManagerResourceIds();

    /**
     * Get all blocked taskmanagers.
     *
     * @return a collection containing all blocked taskmanagers
     */
    Collection<BlockedTaskManager> getAllBlockedTaskManagers();

    /**
     * Remove timeout nodes.
     *
     * @param currentTimeMillis current time
     * @return the removed nodes
     */
    Collection<BlockedNode> removeTimeoutNodes(long currentTimeMillis);

    /**
     * Remove timeout taskmanagers.
     *
     * @param currentTimeMillis current time
     * @return the removed taskmanagers
     */
    Collection<BlockedTaskManager> removeTimeoutTaskManagers(long currentTimeMillis);

    /**
     * Get report times of specified node.
     *
     * @param nodeId id of node
     * @return report times
     */
    int getReportTimesOfNode(String nodeId);
}
