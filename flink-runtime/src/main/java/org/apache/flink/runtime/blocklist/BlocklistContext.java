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

import java.util.Collection;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** This class is responsible for blocking and unblocking resources. */
public interface BlocklistContext {

    /**
     * Block resources on the nodes.
     *
     * @param blockedNodes the nodes to block resources
     */
    void blockResources(Collection<BlockedNode> blockedNodes);

    /**
     * Unblock resources on the nodes.
     *
     * @param unblockedNodes the nodes to unblock resources
     */
    void unblockResources(Collection<BlockedNode> unblockedNodes);

    /**
     * Block task managers.
     *
     * @param blockedTaskManagers the nodes to block resources
     */
    void blockTaskManagers(Collection<BlockedTaskManager> blockedTaskManagers);

    /**
     * Unblock task managers.
     *
     * @param unblockedTaskManagers the nodes to unblock resources
     */
    void unblockTaskManagers(Collection<BlockedTaskManager> unblockedTaskManagers);

    /**
     * Indicate blocked node/taskmanager type which decide how to process it.
     *
     * <p>eg: PENDING(Not to process it) FORBID_REQUEST(Just forbid resourcemanager to request
     * resource on it) FORBID_ALLOCATE(Based on FORBID_REQUEST and forbid slot pool/manager to
     * allocate slot to job) EVICTION(Evict taskmanager or node)
     */
    enum BlockedType {
        PENDING(3),
        FORBID_REQUEST(2),
        FORBID_ALLOCATE(1),
        EVICT(0);

        private final int priority;

        BlockedType(int priority) {
            this.priority = priority;
        }

        public int getPriority() {
            return priority;
        }

        public static boolean isForbidAllocateResource(BlockedType blockedType) {
            return checkNotNull(blockedType).getPriority() <= FORBID_ALLOCATE.getPriority();
        }

        public static boolean isForbidRequestResource(BlockedType blockedType) {
            return checkNotNull(blockedType).getPriority() < PENDING.getPriority();
        }

        public static boolean isEvictResource(BlockedType blockedType) {
            return checkNotNull(blockedType).getPriority() <= EVICT.getPriority();
        }
    }
}
