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

import org.apache.flink.configuration.BlocklistOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.clusterframework.types.ResourceID;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.stream.Collectors;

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
        // replace blockedNode2, because blockedNode2Update.endTimestamp >
        // blockedNode2.endTimestamp, but
        // not update blocked type
        BlockedNode blockedNode2Update =
                new BlockedNode("node2", "cause2", 2L, BlocklistContext.BlockedType.PENDING);
        // do nothing because blockedNode3Repeated equals to blockedNode3
        BlockedNode blockedNode3Repeated = new BlockedNode("node3", "cause1", 1L);

        BlockedNodeAdditionResult result =
                blocklistTracker.addNewBlockedNodes(
                        Arrays.asList(blockedNode4, blockedNode2Update, blockedNode3Repeated));

        assertThat(result.getNewlyAddedNodes()).containsExactly(blockedNode4);
        assertThat(result.getMergedNodes()).containsExactly(blockedNode2Update);
        assertThat(blockedNode2Update.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.FORBID_ALLOCATE);
        assertThat(blocklistTracker.getReportTimesOfNode("node2")).isNotEqualTo(1);
        assertThat(blocklistTracker.getAllBlockedNodes())
                .containsExactlyInAnyOrder(
                        blockedNode1, blockedNode3, blockedNode4, blockedNode2Update);

        // replace blockedNode3, because blockedNode3Update.endTimestamp ==
        // blockedNode3.endTimestamp and
        // blockedNode3Update.cause != blockedNode3.cause
        BlockedNode blockedNode3Update = new BlockedNode("node3", "cause2", 1L);
        result = blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode3Update));
        assertThat(result.getNewlyAddedNodes()).isEmpty();
        assertThat(result.getMergedNodes()).containsExactly(blockedNode3Update);
        assertThat(blocklistTracker.getAllBlockedNodes())
                .containsExactlyInAnyOrder(
                        blockedNode1, blockedNode4, blockedNode2Update, blockedNode3Update);

        // update blocked type but not update end timestamp
        BlockedNode blockedNode4Update =
                new BlockedNode("node4", "cause1", 0L, BlocklistContext.BlockedType.EVICT);
        result = blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode4Update));
        assertThat(result.getNewlyAddedNodes()).hasSize(0);
        assertThat(result.getMergedNodes()).hasSize(1);
        assertThat(result.getMergedNodes()).containsExactly(blockedNode4Update);
        assertThat(result.getEvictedNodes()).hasSize(1);
        assertThat(result.getEvictedNodes()).containsExactly(blockedNode4Update);
        assertThat(blockedNode4Update.getEndTimestamp()).isEqualTo(1L);
        assertThat(blocklistTracker.getAllBlockedNodes())
                .containsExactlyInAnyOrder(
                        blockedNode1, blockedNode4Update, blockedNode2Update, blockedNode3Update);

        // Add UNKNOWN node
        BlockedNode unknownNode = new BlockedNode(BlockedNode.UNKNOWN_NODE, "cause1", 0L);
        result = blocklistTracker.addNewBlockedNodes(Collections.singletonList(unknownNode));
        assertThat(result.getNewlyAddedNodes()).hasSize(0);
        assertThat(result.getMergedNodes()).hasSize(0);
    }

    @Test
    void testAddNewBlockedNodes_identifyRepeatedAction() {
        BlockedNode blockedNode1 = new BlockedNode("node1", "cause1", 1L);
        BlockedNode blockedNode2 = new BlockedNode("node1", "cause1", 10L);
        BlockedNode blockedNode3 = new BlockedNode("node1", "cause1", 11L);

        Configuration configuration =
                new Configuration()
                        .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ofMillis(10));
        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker(configuration);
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
    void testAddNewBlockedNodes_limitForbidRequestNodeMaxNumber() {
        BlockedNode blockedNode1 = new BlockedNode("node1", "cause1", 1L);
        BlockedNode blockedNode2 = new BlockedNode("node2", "cause1", 1L);
        BlockedNode blockedNode3 = new BlockedNode("node3", "cause1", 1L);
        BlockedNode blockedNode4 = new BlockedNode("node4", "cause1", 1L);
        BlockedNode blockedNode5 = new BlockedNode("node5", "cause1", 1L);
        BlockedNode blockedNode6 = new BlockedNode("node6", "cause1", 1L);

        DefaultBlocklistTracker blocklistTracker =
                new DefaultBlocklistTracker(
                        new Configuration()
                                .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ZERO)
                                .set(BlocklistOptions.NODE_FORBID_REQUEST_MAX_NUMBER, 5));
        assertThat(blocklistTracker.getNodesNumberByType(BlocklistContext.BlockedType.EVICT))
                .isEqualTo(0);
        assertThat(
                        blocklistTracker.getNodesNumberByType(
                                BlocklistContext.BlockedType.FORBID_REQUEST))
                .isEqualTo(0);
        List<BlockedNode> list =
                Arrays.asList(
                        blockedNode1,
                        blockedNode2,
                        blockedNode3,
                        blockedNode4,
                        blockedNode5,
                        blockedNode6);
        blocklistTracker.addNewBlockedNodes(list);
        assertThat(blocklistTracker.getAllBlockedNodeIds()).hasSize(6);

        blocklistTracker.removeTimeoutNodes(1L);
        assertThat(blocklistTracker.getAllBlockedNodeIds()).hasSize(0);

        blockedNode1.setBlockedType(BlocklistContext.BlockedType.FORBID_REQUEST);
        blockedNode2.setBlockedType(BlocklistContext.BlockedType.FORBID_REQUEST);
        blockedNode3.setBlockedType(BlocklistContext.BlockedType.FORBID_REQUEST);
        blockedNode4.setBlockedType(BlocklistContext.BlockedType.EVICT);
        blockedNode5.setBlockedType(BlocklistContext.BlockedType.EVICT);
        blockedNode6.setBlockedType(BlocklistContext.BlockedType.EVICT);

        // can't evict blockedNode6
        blocklistTracker.addNewBlockedNodes(list);
        assertThat(blocklistTracker.getAllBlockedNodeIds()).hasSize(6);
        assertThat(blocklistTracker.getAllBlockedNodes()).contains(blockedNode6);
        assertThat(blockedNode6.getBlockedType()).isEqualTo(BlocklistContext.BlockedType.PENDING);

        // can't evict node6 but merge it
        BlockedNode blockedNode6Update =
                new BlockedNode("node6", "cause1", 2L, BlocklistContext.BlockedType.EVICT);
        blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode6Update));
        assertThat(blocklistTracker.getAllBlockedNodes()).contains(blockedNode6Update);
        assertThat(blockedNode6Update.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);
        assertThat(blockedNode6Update.getEndTimestamp()).isEqualTo(2L);

        // update blockedNode1
        BlockedNode blockedNode1Update =
                new BlockedNode("node1", "cause1", 1L, BlocklistContext.BlockedType.EVICT);
        blocklistTracker.addNewBlockedNodes(Collections.singletonList(blockedNode1Update));
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(6);
        assertThat(blocklistTracker.getAllBlockedNodes()).contains(blockedNode1Update);
        assertThat(blocklistTracker.getAllBlockedNodes()).doesNotContain(blockedNode1);
        assertThat(blocklistTracker.getNodesNumberByType(BlocklistContext.BlockedType.EVICT))
                .isEqualTo(5);
        assertThat(
                        blocklistTracker.getNodesNumberByType(
                                BlocklistContext.BlockedType.FORBID_REQUEST))
                .isEqualTo(5);
    }

    @Test
    void testAddNewBlockedTaskManagers() {
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 1L);

        BlocklistTracker blocklistTracker =
                new DefaultBlocklistTracker(
                        new Configuration()
                                .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ZERO)
                                .set(BlocklistOptions.NODE_FORBID_REQUEST_THRESHOLD, 2)
                                .set(BlocklistOptions.NODE_EVICT_THRESHOLD, 3));

        // test upgrade blocked type of node
        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager1));
        assertThat(blocklistTracker.getReportTimesOfNode("node1")).isEqualTo(1);
        BlockedNode blockedNode1 =
                new BlockedNode(
                        blockedTaskManager1.getNodeId(),
                        blockedTaskManager1.getCause(),
                        blockedTaskManager1.getEndTimestamp(),
                        BlocklistContext.BlockedType.PENDING);
        assertThat(blocklistTracker.getAllBlockedNodes()).containsExactly(blockedNode1);

        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager2));
        assertThat(blocklistTracker.getReportTimesOfNode("node1")).isEqualTo(2);
        assertThat(blocklistTracker.getAllBlockedNodes()).doesNotContain(blockedNode1);
        blockedNode1.setBlockedType(BlocklistContext.BlockedType.FORBID_REQUEST);
        assertThat(blocklistTracker.getAllBlockedNodes()).containsExactly(blockedNode1);

        BlockedTaskManagerAdditionResult result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager3));
        assertThat(result.getEvictedNodes()).hasSize(1);
        assertThat(blocklistTracker.getReportTimesOfNode("node1")).isEqualTo(3);
        assertThat(blocklistTracker.getAllBlockedNodes()).doesNotContain(blockedNode1);
        blockedNode1.setEndTimestamp(
                blocklistTracker.getAllBlockedNodes().iterator().next().getEndTimestamp());
        blockedNode1.setBlockedType(BlocklistContext.BlockedType.EVICT);
        assertThat(blocklistTracker.getAllBlockedNodes()).containsExactly(blockedNode1);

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

        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Arrays.asList(
                                blockedTaskManager4, blockedTaskManager5, blockedTaskManager6));

        assertThat(result.getNewlyAddedTaskManagers()).containsExactly(blockedTaskManager4);
        assertThat(result.getMergedTaskManagers()).containsExactly(blockedTaskManager5);
        assertThat(result.getEvictedNodes()).hasSize(0);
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

        Configuration configuration =
                new Configuration()
                        .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ofMillis(10));
        BlocklistTracker blocklistTracker = new DefaultBlocklistTracker(configuration);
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

        // test identify repeated blocked node by add task manager
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);

        // test add repeated node by add new task manager
        BlockedTaskManager blockedTaskManager4 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 20L);
        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager4));
        assertThat(result.getNewlyAddedTaskManagers()).hasSize(1);
        assertThat(result.getNewlyAddedTaskManagers()).containsExactly(blockedTaskManager4);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);

        // update node type to FORBID_ALLOCATE
        BlockedNode node = new BlockedNode("node1", "cause1", 1L);
        blocklistTracker.addNewBlockedNodes(Collections.singletonList(node));
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes()).containsExactly(node);
        assertThat(node.getEndTimestamp()).isEqualTo(11L);
        assertThat(node.getBlockedType()).isEqualTo(BlocklistContext.BlockedType.FORBID_ALLOCATE);

        // upgrade directly node type to EVICT
        BlockedTaskManager blockedTaskManager5 =
                new BlockedTaskManager("node1", ResourceID.generate(), "cause1", 21L);
        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager5));
        assertThat(result.getNewlyAddedTaskManagers()).hasSize(1);
        assertThat(result.getNewlyAddedTaskManagers()).containsExactly(blockedTaskManager5);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.EVICT);
    }

    @Test
    void testAddNewBlockedTaskManagers_limitForbidRequestNodeMaxNumber() {
        List<BlockedTaskManager> list = new LinkedList<>();
        for (int i = 1; i <= 6; i++) {
            list.add(
                    new BlockedTaskManager("node" + i, new ResourceID("tm" + i + 1), "cause1", 1L));
            list.add(
                    new BlockedTaskManager("node" + i, new ResourceID("tm" + i + 2), "cause1", 2L));
        }

        DefaultBlocklistTracker blocklistTracker =
                new DefaultBlocklistTracker(
                        new Configuration()
                                .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ZERO)
                                .set(BlocklistOptions.NODE_FORBID_REQUEST_MAX_NUMBER, 5));
        blocklistTracker.addNewBlockedTaskManagers(list);
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(12);
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).containsAll(list);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(6);
        assertThat(
                        blocklistTracker.getAllBlockedNodes().stream()
                                .map(BlockedNode::getBlockedType)
                                .collect(Collectors.toList()))
                .containsExactlyInAnyOrder(
                        BlocklistContext.BlockedType.FORBID_REQUEST,
                        BlocklistContext.BlockedType.FORBID_REQUEST,
                        BlocklistContext.BlockedType.FORBID_REQUEST,
                        BlocklistContext.BlockedType.FORBID_REQUEST,
                        BlocklistContext.BlockedType.FORBID_REQUEST,
                        BlocklistContext.BlockedType.PENDING);

        BlockedTaskManager taskManager =
                new BlockedTaskManager("node1", new ResourceID("tm13"), "cause1", 2L);
        BlockedTaskManagerAdditionResult result =
                blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(taskManager));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).contains(taskManager);
        assertThat(blocklistTracker.getAllBlockedNodes().stream().map(BlockedNode::getBlockedType))
                .containsOnlyOnce(BlocklistContext.BlockedType.EVICT);
        assertThat(result.getEvictedNodes()).hasSize(1);
        assertThat(
                        result.getEvictedNodes().stream()
                                .map(BlockedNode::getNodeId)
                                .collect(Collectors.toList()))
                .containsExactly("node1");

        BlockedTaskManager taskManager1 =
                new BlockedTaskManager("node1", new ResourceID("tm14"), "cause1", 3L);
        result =
                blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(taskManager1));
        assertThat(result.getEvictedNodes()).hasSize(0);
    }

    @Test
    void testAddNewBlockedTaskManagers_taskManagerUpgradeToEvict() {
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 2L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 3L);

        // Set taskmanager evict threshold to 3
        DefaultBlocklistTracker blocklistTracker =
                new DefaultBlocklistTracker(
                        new Configuration()
                                .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ZERO)
                                .set(BlocklistOptions.TASKMANAGER_EVICT_THRESHOLD, 3));

        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager1));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager1);
        assertThat(blockedTaskManager1.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.FORBID_ALLOCATE);

        // blocked type of blockedTaskManager2 is FORBID_ALLOCATE and node1 is PENDING
        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager2));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager2);
        assertThat(blockedTaskManager2.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.FORBID_ALLOCATE);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);

        // blocked type of blockedTaskManager2 is EVICT and node1 is PENDING
        BlockedTaskManagerAdditionResult result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager3));
        assertThat(result.getEvictedTaskManagers()).hasSize(1);
        assertThat(result.getEvictedTaskManagers()).containsExactly(blockedTaskManager3);
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager3);
        assertThat(blockedTaskManager3.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.EVICT);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);
    }

    @Test
    void testAddNewBlockedTaskManagers_taskManagerMaxEvictNumber() {
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 2L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm2"),
                        "cause1",
                        3L,
                        BlocklistContext.BlockedType.EVICT);
        BlockedTaskManager blockedTaskManager4 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm3"),
                        "cause1",
                        3L,
                        BlocklistContext.BlockedType.EVICT);

        // Set taskmanager evict threshold and max number to 2
        DefaultBlocklistTracker blocklistTracker =
                new DefaultBlocklistTracker(
                        new Configuration()
                                .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ZERO)
                                .set(BlocklistOptions.TASKMANAGER_EVICT_THRESHOLD, 2)
                                .set(BlocklistOptions.TASKMANAGER_EVICT_MAX_NUMBER, 2));

        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager1));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager1);
        assertThat(blockedTaskManager1.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.FORBID_ALLOCATE);

        // blocked type of blockedTaskManager2 is EVICT and node1 is PENDING
        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager2));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager2);
        assertThat(blockedTaskManager2.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.EVICT);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);

        // blocked type of blockedTaskManager3 is EVICT and node1 is FORBID_REQUEST
        BlockedTaskManagerAdditionResult result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager3));
        assertThat(result.getEvictedTaskManagers()).hasSize(1);
        assertThat(result.getEvictedTaskManagers()).containsExactly(blockedTaskManager3);
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(2);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactlyInAnyOrder(blockedTaskManager2, blockedTaskManager3);
        assertThat(blockedTaskManager3.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.EVICT);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.FORBID_REQUEST);

        // blocked type of blockedTaskManager4 is Pending and node1 is EVICT
        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager4));
        assertThat(result.getEvictedTaskManagers()).hasSize(0);
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(3);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactlyInAnyOrder(
                        blockedTaskManager2, blockedTaskManager3, blockedTaskManager4);
        assertThat(blockedTaskManager4.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedNodes().iterator().next().getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.EVICT);
    }

    @Test
    void testAddNewBlockedTaskManagers_taskManagerNotUpgrading() {
        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm1"),
                        "cause1",
                        1L,
                        BlocklistContext.BlockedType.FORBID_ALLOCATE,
                        false,
                        true);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm1"),
                        "cause1",
                        2L,
                        BlocklistContext.BlockedType.PENDING,
                        false,
                        true);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm2"),
                        "cause1",
                        3L,
                        BlocklistContext.BlockedType.PENDING,
                        false,
                        true);

        // Set taskmanager evict threshold to 3
        DefaultBlocklistTracker blocklistTracker =
                new DefaultBlocklistTracker(
                        new Configuration()
                                .set(BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL, Duration.ZERO)
                                .set(BlocklistOptions.TASKMANAGER_EVICT_THRESHOLD, 3));

        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager1));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager1);

        // no blocked nodes
        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager2));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(1);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager2);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(0);

        // no blocked nodes
        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager3));
        assertThat(blocklistTracker.getAllBlockedTaskManagers()).hasSize(2);
        assertThat(blocklistTracker.getAllBlockedNodes()).hasSize(0);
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
        assertThat(blocklistTracker.getReportTimesOfNode("node1"))
                .isEqualTo(BlocklistOptions.NODE_FORBID_REQUEST_THRESHOLD.defaultValue());
        assertThat(blocklistTracker.getReportTimesOfNode("node2"))
                .isEqualTo(BlocklistOptions.NODE_FORBID_REQUEST_THRESHOLD.defaultValue());
        assertThat(blocklistTracker.getReportTimesOfNode("node3"))
                .isEqualTo(BlocklistOptions.NODE_FORBID_REQUEST_THRESHOLD.defaultValue());

        Collection<BlockedNode> removedNodes = blocklistTracker.removeTimeoutNodes(2L);
        assertThat(removedNodes).containsExactlyInAnyOrder(blockedNode1, blockedNode2);
        assertThat(blocklistTracker.getAllBlockedNodeIds()).containsExactlyInAnyOrder("node3");
        assertThat(blocklistTracker.getReportTimesOfNode("node1")).isEqualTo(0);
        assertThat(blocklistTracker.getReportTimesOfNode("node2")).isEqualTo(0);
        assertThat(blocklistTracker.getReportTimesOfNode("node3"))
                .isEqualTo(BlocklistOptions.NODE_FORBID_REQUEST_THRESHOLD.defaultValue());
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

    @Test
    void testAddNewBlockedTaskManagers_evictAware_minMergeInterval() {

        BlockedTaskManager blockedTaskManager1 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 1L);
        BlockedTaskManager blockedTaskManager2 =
                new BlockedTaskManager("node1", new ResourceID("tm1"), "cause1", 2L);
        BlockedTaskManager blockedTaskManager3 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm1"),
                        "cause1",
                        3L,
                        BlocklistContext.BlockedType.EVICT);

        BlockedTaskManager blockedTaskManager4 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm2"),
                        "cause1",
                        3L,
                        BlocklistContext.BlockedType.EVICT,
                        true,
                        false);

        BlockedTaskManager blockedTaskManager5 =
                new BlockedTaskManager(
                        "node1",
                        new ResourceID("tm2"),
                        "cause1",
                        6L,
                        BlocklistContext.BlockedType.FORBID_ALLOCATE,
                        true,
                        false);

        BlocklistTracker blocklistTracker =
                new DefaultBlocklistTracker(
                        new Configuration()
                                .set(
                                        BlocklistOptions.RESOURCE_MIN_MERGE_INTERVAL,
                                        Duration.ofMillis(2L)));

        // Test min merge interval for blocked taskmanagers.
        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager1));
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager1);

        blocklistTracker.addNewBlockedTaskManagers(Collections.singletonList(blockedTaskManager2));
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager1);

        // Test evict aware.
        BlockedTaskManagerAdditionResult result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager3));
        assertThat(result.getEvictedTaskManagers()).containsExactly(blockedTaskManager3);
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactly(blockedTaskManager3);
        assertThat(blockedTaskManager3.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.EVICT);

        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager4));
        assertThat(result.getEvictedTaskManagers()).isEmpty();
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactlyInAnyOrder(blockedTaskManager3, blockedTaskManager4);
        assertThat(blockedTaskManager4.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.PENDING);

        result =
                blocklistTracker.addNewBlockedTaskManagers(
                        Collections.singletonList(blockedTaskManager5));
        assertThat(result.getEvictedTaskManagers()).isEmpty();
        assertThat(blocklistTracker.getAllBlockedTaskManagers())
                .containsExactlyInAnyOrder(blockedTaskManager3, blockedTaskManager5);
        assertThat(blockedTaskManager5.getBlockedType())
                .isEqualTo(BlocklistContext.BlockedType.FORBID_ALLOCATE);
    }
}
