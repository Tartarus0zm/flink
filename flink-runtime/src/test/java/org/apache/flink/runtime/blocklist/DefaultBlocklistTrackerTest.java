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

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link DefaultBlocklistTracker}. */
class DefaultBlocklistTrackerTest {

    @Test
    void testAddNewBlockedNodes() {
        BlockedNode blockedNode1 = new BlockedNode("node1", "cause1", 1L);
        BlockedNode blockedNode2 = new BlockedNode("node2", "cause1", 1L);
        BlockedNode blockedNode3 = new BlockedNode("node3", "cause1", 1L);

        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker();

        blocklistTracker.addNewBlockedNodes(
                Arrays.asList(blockedNode1, blockedNode2, blockedNode3));
        assertThat(blocklistTracker.getAllBlockedNodeIds())
                .containsExactlyInAnyOrder("node1", "node2", "node3");

        // should be added
        BlockedNode blockedNode4 = new BlockedNode("node4", "cause1", 1L);
        // replace blockedNode2, because blockedNode5.endTimestamp > blockedNode2.endTimestamp
        BlockedNode blockedNode5 = new BlockedNode("node2", "cause2", 2L);
        // do nothing because blockedNode6 equals to blockedNode3
        BlockedNode blockedNode6 = new BlockedNode("node3", "cause1", 1L);

        BlockedNodeAdditionResult result =
                blocklistTracker.addNewBlockedNodes(
                        Arrays.asList(blockedNode4, blockedNode5, blockedNode6));

        assertThat(result.getNewlyAddedNodes()).containsExactly(blockedNode4);
        assertThat(result.getMergedNodes()).containsExactly(blockedNode5);
        assertThat(blocklistTracker.getAllBlockedNodes())
                .containsExactlyInAnyOrder(blockedNode1, blockedNode3, blockedNode4, blockedNode5);

        // replace blockedNode3, because blockedNode7.endTimestamp == blockedNode3.endTimestamp and
        // blockedNode7.cause != blockedNode3.cause
        BlockedNode blockedNode7 = new BlockedNode("node3", "cause2", 1L);

        result = blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode7));

        assertThat(result.getNewlyAddedNodes()).isEmpty();
        assertThat(result.getMergedNodes()).containsExactly(blockedNode7);
        assertThat(blocklistTracker.getAllBlockedNodes())
                .containsExactlyInAnyOrder(blockedNode1, blockedNode4, blockedNode5, blockedNode7);
    }

    @Test
    void testAddNewBlockedNodes_identifyRepeatedAction() {
        BlockedNode blockedNode1 = new BlockedNode("node1", "cause1", 1L);
        BlockedNode blockedNode2 = new BlockedNode("node1", "cause1", 10L);
        BlockedNode blockedNode3 = new BlockedNode("node1", "cause1", 11L);

        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker(10L);
        blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode1));
        assertThat(blocklistTracker.getAllBlockedNodes()).containsExactly(blockedNode1);

        // Add repeated action
        BlockedNodeAdditionResult result =
                blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode2));
        assertThat(result.getNewlyAddedNodes()).hasSize(0);
        assertThat(result.getMergedNodes()).hasSize(0);
        assertThat(blocklistTracker.getAllBlockedNodes()).containsExactly(blockedNode1);

        // Add not repeated action
        result = blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode3));
        assertThat(result.getMergedNodes()).hasSize(1);
        assertThat(result.getMergedNodes()).containsExactly(blockedNode3);
        assertThat(blocklistTracker.getAllBlockedNodes()).containsExactly(blockedNode3);
    }

    @Test
    void testAddNewBlockedTaskManagers() {
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);

        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker();

        blocklistTracker.addNewBlockedTaskManagers(
                Arrays.asList(blockedTaskManager1, blockedTaskManager2, blockedTaskManager3));
        assertThat(blocklistTracker.getAllBlockedTaskManagerResourceIds())
                .containsExactlyInAnyOrder(
                        blockedTaskManager1.getResourceId(),
                        blockedTaskManager2.getResourceId(),
                        blockedTaskManager3.getResourceId());

        // should be added
        BlockedTaskManager blockedTaskManager4 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);
        // replace blockedTaskManager2, because blockedTaskManager5.endTimestamp >
        // blockedTaskManager2.endTimestamp
        BlockedTaskManager blockedTaskManager5 =
                new BlockedTaskManager("node1", blockedTaskManager2.getResourceId(), "cause1", 2L);
        // do nothing because blockedTaskManager6 equals to blockedTaskManager3
        BlockedTaskManager blockedTaskManager6 =
                new BlockedTaskManager("node1", blockedTaskManager3.getResourceId(), "cause1", 1L);

        BlockedTaskManagerAdditionResult result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Arrays.asList(
                                blockedTaskManager4, blockedTaskManager5, blockedTaskManager6));

        assertThat(result.getNewlyAddedTaskManagers()).containsExactly(blockedTaskManager4);
        assertThat(result.getMergedTaskManagers()).containsExactly(blockedTaskManager5);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactlyInAnyOrder(
                        blockedTaskManager1,
                        blockedTaskManager3,
                        blockedTaskManager4,
                        blockedTaskManager5);

        // replace blockedTaskManager3, because blockedTaskManager7.endTimestamp ==
        // blockedTaskManager3.endTimestamp and
        // blockedTaskManager7.cause != blockedTaskManager3.cause
        BlockedTaskManager blockedTaskManager7 =
                new BlockedTaskManager("node1", blockedTaskManager3.getResourceId(), "cause2", 1L);

        // replace blockedTaskManager5, because blockedTaskManager8.endTimestamp ==
        // blockedTaskManager4.endTimestamp and
        // blockedTaskManager8.nodeId != blockedTaskManager4.nodeId
        BlockedTaskManager blockedTaskManager8 =
                new BlockedTaskManager("node2", blockedTaskManager4.getResourceId(), "cause1", 1L);

        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Arrays.asList(blockedTaskManager7, blockedTaskManager8));

        assertThat(result.getNewlyAddedTaskManagers()).isEmpty();
        assertThat(result.getMergedTaskManagers())
                .containsExactlyInAnyOrder(blockedTaskManager7, blockedTaskManager8);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactlyInAnyOrder(
                        blockedTaskManager1,
                        blockedTaskManager5,
                        blockedTaskManager7,
                        blockedTaskManager8);
    }

    @Test
    void testAddNewBlockedTaskManagers_identifyRepeatedAction() {
        ResourceID resourceID1 = new ResourceID("tm1");
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", resourceID1, "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node1", resourceID1, "cause1", 10L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager("node1", resourceID1, "cause1", 11L);

        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker(10L);
        blocklistTracker.addNewBlockedTaskManagers(Collections.singleton(blockedTaskManager1));
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager1);

        // Add repeated action
        BlockedTaskManagerAdditionResult result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singleton(blockedTaskManager2));
        assertThat(result.getNewlyAddedTaskManagers()).hasSize(0);
        assertThat(result.getMergedTaskManagers()).hasSize(0);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactlyInAnyOrder(blockedTaskManager1);

        // Add not repeated action
        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singleton(blockedTaskManager3));
        assertThat(result.getMergedTaskManagers()).hasSize(1);
        assertThat(result.getMergedTaskManagers()).containsExactly(blockedTaskManager3);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager3);
    }

    @Test
    void testRemoveTimeoutNodes() {
        BlockedNode blockedNode1 = new BlockedNode("node1", "cause1", 1L);
        BlockedNode blockedNode2 = new BlockedNode("node2", "cause1", 2L);
        BlockedNode blockedNode3 = new BlockedNode("node3", "cause1", 3L);

        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker();

        blocklistTracker.addNewBlockedNodes(
                Arrays.asList(blockedNode1, blockedNode2, blockedNode3));
        assertThat(blocklistTracker.getAllBlockedNodeIds())
                .containsExactlyInAnyOrder("node1", "node2", "node3");

        Collection<BlockedNode> removedNodes = blocklistTracker.removeTimeoutNodes(2L);
        assertThat(removedNodes).containsExactlyInAnyOrder(blockedNode1, blockedNode2);
        assertThat(blocklistTracker.getAllBlockedNodeIds()).containsExactlyInAnyOrder("node3");
    }

    @Test
    void testRemoveTimeoutTaskManagers() {
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 2L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 3L);

        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker();

        blocklistTracker.addNewBlockedTaskManagers(
                Arrays.asList(blockedTaskManager1, blockedTaskManager2, blockedTaskManager3));
        assertThat(blocklistTracker.getAllBlockedTaskManagerResourceIds())
                .containsExactlyInAnyOrder(
                        blockedTaskManager1.getResourceId(),
                        blockedTaskManager2.getResourceId(),
                        blockedTaskManager3.getResourceId());

        Collection<BlockedTaskManager> removedTimeoutTaskManagers =
                blocklistTracker.removeTimeoutTaskManagers(2L);
        assertThat(removedTimeoutTaskManagers)
                .containsExactlyInAnyOrder(blockedTaskManager1, blockedTaskManager2);
        assertThat(blocklistTracker.getAllBlockedTaskManagerResourceIds())
                .containsExactlyInAnyOrder(blockedTaskManager3.getResourceId());
    }
}
