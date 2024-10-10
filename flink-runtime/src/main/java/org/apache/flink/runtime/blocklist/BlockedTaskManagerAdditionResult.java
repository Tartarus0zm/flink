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
import java.util.Collections;

import static org.apache.flink.util.Preconditions.checkNotNull;

/** The result of adding new blocked taskmanagers. */
class BlockedTaskManagerAdditionResult {

    private final Collection<BlockedTaskManager> newlyAddedTaskManagers;
    private final Collection<BlockedTaskManager> mergedTaskManagers;
    private final Collection<BlockedTaskManager> evictedTaskManagers;
    private final Collection<BlockedNode> evictedNodes;

    BlockedTaskManagerAdditionResult(
            Collection<BlockedTaskManager> newlyAddedTaskManagers,
            Collection<BlockedTaskManager> mergedTaskManagers,
            Collection<BlockedTaskManager> evictedTaskManagers,
            Collection<BlockedNode> evictNodes) {
        this.newlyAddedTaskManagers = checkNotNull(newlyAddedTaskManagers);
        this.mergedTaskManagers = checkNotNull(mergedTaskManagers);
        this.evictedTaskManagers = evictedTaskManagers;
        this.evictedNodes = evictNodes;
    }

    public Collection<BlockedTaskManager> getNewlyAddedTaskManagers() {
        return Collections.unmodifiableCollection(newlyAddedTaskManagers);
    }

    public Collection<BlockedTaskManager> getMergedTaskManagers() {
        return mergedTaskManagers;
    }

    public Collection<BlockedTaskManager> getEvictedTaskManagers() {
        return evictedTaskManagers;
    }

    public Collection<BlockedNode> getEvictedNodes() {
        return evictedNodes;
    }
}
