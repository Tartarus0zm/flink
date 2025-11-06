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

package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobmaster.SlotInfo;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.scheduler.ExecutionSlotSharingGroup;
import org.apache.flink.runtime.scheduler.LogicalTaskManagerDeployment;
import org.apache.flink.runtime.scheduler.TestingPhysicalSlot;
import org.apache.flink.runtime.taskmanager.LocalTaskManagerLocation;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link PreArrangementRequestSlotMatchingStrategy}. */
public class PreArrangementRequestSlotMatchingStrategyTest {

    /** This test ensures that new slots are matched with the advice of the pending requests. */
    @Test
    public void testNewSlotsAreMatchedWithAdvice() {
        final PreArrangementRequestSlotMatchingStrategy strategy =
                new PreArrangementRequestSlotMatchingStrategy(3);

        final AllocationID allocationId1 = new AllocationID();
        final AllocationID allocationId2 = new AllocationID();
        final AllocationID allocationId3 = new AllocationID();
        final AllocationID allocationId4 = new AllocationID();
        final AllocationID allocationId5 = new AllocationID();
        final AllocationID allocationId6 = new AllocationID();
        final AllocationID allocationId7 = new AllocationID();
        final AllocationID allocationId8 = new AllocationID();

        LocalTaskManagerLocation localTaskManagerLocation1 = new LocalTaskManagerLocation();
        LocalTaskManagerLocation localTaskManagerLocation2 = new LocalTaskManagerLocation();
        LocalTaskManagerLocation localTaskManagerLocation3 = new LocalTaskManagerLocation();
        final Collection<TestingPhysicalSlot> slots =
                Arrays.asList(
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId6)
                                .withTaskManagerLocation(localTaskManagerLocation2)
                                .build(),
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId1)
                                .withTaskManagerLocation(localTaskManagerLocation1)
                                .build(),
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId2)
                                .withTaskManagerLocation(localTaskManagerLocation1)
                                .build(),
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId3)
                                .withTaskManagerLocation(localTaskManagerLocation2)
                                .build(),
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId4)
                                .withTaskManagerLocation(localTaskManagerLocation2)
                                .build(),
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId5)
                                .withTaskManagerLocation(localTaskManagerLocation1)
                                .build(),
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId7)
                                .withTaskManagerLocation(localTaskManagerLocation3)
                                .build(),
                        TestingPhysicalSlot.builder()
                                .withAllocationID(allocationId8)
                                .withTaskManagerLocation(localTaskManagerLocation3)
                                .build());
        Map<ResourceID, Set<AllocationID>> taskManagerSlots = new HashMap<>();
        taskManagerSlots.put(
                localTaskManagerLocation1.getResourceID(),
                new HashSet<>(Arrays.asList(allocationId1, allocationId2, allocationId5)));
        taskManagerSlots.put(
                localTaskManagerLocation2.getResourceID(),
                new HashSet<>(Arrays.asList(allocationId3, allocationId4, allocationId6)));
        taskManagerSlots.put(
                localTaskManagerLocation3.getResourceID(),
                new HashSet<>(Arrays.asList(allocationId7, allocationId8)));

        ExecutionSlotSharingGroup executionSlotSharingGroup1 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest1 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup1),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        ExecutionSlotSharingGroup executionSlotSharingGroup2 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest2 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup2),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        ExecutionSlotSharingGroup executionSlotSharingGroup3 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest3 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup3),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        ExecutionSlotSharingGroup executionSlotSharingGroup4 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest4 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup4),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        ExecutionSlotSharingGroup executionSlotSharingGroup5 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest5 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup5),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        ExecutionSlotSharingGroup executionSlotSharingGroup6 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest6 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup6),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        ExecutionSlotSharingGroup executionSlotSharingGroup7 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest7 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup7),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        ExecutionSlotSharingGroup executionSlotSharingGroup8 = new ExecutionSlotSharingGroup();
        PendingRequest slotRequest8 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(executionSlotSharingGroup8),
                        ResourceProfile.UNKNOWN,
                        Collections.emptyList());

        LogicalTaskManagerDeployment logicalTaskManagerDeployment1 =
                new LogicalTaskManagerDeployment();
        LogicalTaskManagerDeployment logicalTaskManagerDeployment2 =
                new LogicalTaskManagerDeployment();
        LogicalTaskManagerDeployment logicalTaskManagerDeployment3 =
                new LogicalTaskManagerDeployment();
        logicalTaskManagerDeployment1.addEssg(executionSlotSharingGroup1);
        logicalTaskManagerDeployment1.addEssg(executionSlotSharingGroup2);
        logicalTaskManagerDeployment1.addEssg(executionSlotSharingGroup5);
        logicalTaskManagerDeployment2.addEssg(executionSlotSharingGroup3);
        logicalTaskManagerDeployment2.addEssg(executionSlotSharingGroup4);
        logicalTaskManagerDeployment2.addEssg(executionSlotSharingGroup6);
        logicalTaskManagerDeployment3.addEssg(executionSlotSharingGroup7);
        logicalTaskManagerDeployment3.addEssg(executionSlotSharingGroup8);

        final Collection<PendingRequest> pendingRequests =
                Arrays.asList(
                        slotRequest1,
                        slotRequest2,
                        slotRequest3,
                        slotRequest4,
                        slotRequest5,
                        slotRequest6,
                        slotRequest7,
                        slotRequest8);

        Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment> slotArrangements =
                new HashMap<>();
        slotArrangements.put(executionSlotSharingGroup1, logicalTaskManagerDeployment1);
        slotArrangements.put(executionSlotSharingGroup2, logicalTaskManagerDeployment1);
        slotArrangements.put(executionSlotSharingGroup5, logicalTaskManagerDeployment1);
        slotArrangements.put(executionSlotSharingGroup3, logicalTaskManagerDeployment2);
        slotArrangements.put(executionSlotSharingGroup4, logicalTaskManagerDeployment2);
        slotArrangements.put(executionSlotSharingGroup6, logicalTaskManagerDeployment2);
        slotArrangements.put(executionSlotSharingGroup7, logicalTaskManagerDeployment3);
        slotArrangements.put(executionSlotSharingGroup8, logicalTaskManagerDeployment3);

        strategy.notifySlotArrangementAdvice(slotArrangements);

        final Collection<RequestSlotMatchingStrategy.RequestSlotMatch> requestSlotMatches =
                strategy.matchRequestsAndSlots(slots, pendingRequests, taskManagerSlots);
        assertThat(requestSlotMatches).hasSize(8);

        Map<ResourceID, Set<PendingRequest>> slotRequestMatchLocation = new HashMap<>();
        Map<ResourceID, Set<PhysicalSlot>> slotMatchLocation = new HashMap<>();
        for (RequestSlotMatchingStrategy.RequestSlotMatch requestSlotMatch : requestSlotMatches) {
            slotRequestMatchLocation
                    .computeIfAbsent(
                            requestSlotMatch.getSlot().getTaskManagerLocation().getResourceID(),
                            (ignore) -> new HashSet<>())
                    .add(requestSlotMatch.getPendingRequest());

            slotMatchLocation
                    .computeIfAbsent(
                            requestSlotMatch.getSlot().getTaskManagerLocation().getResourceID(),
                            (ignore) -> new HashSet<>())
                    .add(requestSlotMatch.getSlot());
        }

        assertThat(logicalTaskManagerDeployment1.getTaskManagerId()).isNotNull();
        assertThat(logicalTaskManagerDeployment2.getTaskManagerId()).isNotNull();
        assertThat(logicalTaskManagerDeployment3.getTaskManagerId()).isNotNull();

        assertThat(slotRequestMatchLocation).hasSize(3);
        assertThat(slotRequestMatchLocation.get(logicalTaskManagerDeployment1.getTaskManagerId()))
                .containsExactlyInAnyOrder(slotRequest1, slotRequest2, slotRequest5);
        assertThat(slotRequestMatchLocation.get(logicalTaskManagerDeployment2.getTaskManagerId()))
                .containsExactlyInAnyOrder(slotRequest3, slotRequest4, slotRequest6);
        assertThat(slotRequestMatchLocation.get(logicalTaskManagerDeployment3.getTaskManagerId()))
                .containsExactlyInAnyOrder(slotRequest7, slotRequest8);

        assertThat(slotMatchLocation).hasSize(3);
        assertThat(slotMatchLocation.get(logicalTaskManagerDeployment1.getTaskManagerId()))
                .hasSize(3);
        assertThat(
                        slotMatchLocation.get(logicalTaskManagerDeployment1.getTaskManagerId())
                                .stream()
                                .map(SlotInfo::getAllocationId)
                                .collect(Collectors.toList()))
                .containsAll(
                        taskManagerSlots.get(logicalTaskManagerDeployment1.getTaskManagerId()));

        assertThat(slotMatchLocation.get(logicalTaskManagerDeployment2.getTaskManagerId()))
                .hasSize(3);
        assertThat(
                        slotMatchLocation.get(logicalTaskManagerDeployment2.getTaskManagerId())
                                .stream()
                                .map(SlotInfo::getAllocationId)
                                .collect(Collectors.toList()))
                .containsAll(
                        taskManagerSlots.get(logicalTaskManagerDeployment2.getTaskManagerId()));

        assertThat(slotMatchLocation.get(logicalTaskManagerDeployment3.getTaskManagerId()))
                .hasSize(2);
        assertThat(taskManagerSlots.get(logicalTaskManagerDeployment3.getTaskManagerId()))
                .containsAll(
                        slotMatchLocation.get(logicalTaskManagerDeployment3.getTaskManagerId())
                                .stream()
                                .map(SlotInfo::getAllocationId)
                                .collect(Collectors.toList()));
    }
}
