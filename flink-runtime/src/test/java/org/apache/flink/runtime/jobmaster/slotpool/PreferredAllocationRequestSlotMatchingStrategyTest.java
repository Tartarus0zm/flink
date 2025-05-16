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

package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.scheduler.TestingPhysicalSlot;
import org.apache.flink.runtime.taskmanager.LocalTaskManagerLocation;
import org.apache.flink.runtime.taskmanager.TaskManagerLocation;
import org.apache.flink.util.TestLoggerExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the {@link PreferredAllocationRequestSlotMatchingStrategy}. */
@ExtendWith(TestLoggerExtension.class)
public class PreferredAllocationRequestSlotMatchingStrategyTest {

    /**
     * This test ensures that new slots are matched against the preferred allocationIds of the
     * pending requests.
     */
    @Test
    public void testNewSlotsAreMatchedAgainstPreferredAllocationIDs() throws Exception {
        final PreferredAllocationRequestSlotMatchingStrategy strategy =
                PreferredAllocationRequestSlotMatchingStrategy.INSTANCE;

        final AllocationID allocationId1 = new AllocationID();
        final AllocationID allocationId2 = new AllocationID();

        final Collection<TestingPhysicalSlot> slots =
                Arrays.asList(
                        TestingPhysicalSlot.builder().withAllocationID(allocationId1).build(),
                        TestingPhysicalSlot.builder().withAllocationID(allocationId2).build());
        final Collection<PendingRequest> pendingRequests =
                Arrays.asList(
                        PendingRequest.createNormalRequest(
                                new SlotRequestId(),
                                ResourceProfile.UNKNOWN,
                                Collections.singleton(allocationId2)),
                        PendingRequest.createNormalRequest(
                                new SlotRequestId(),
                                ResourceProfile.UNKNOWN,
                                Collections.singleton(allocationId1)));

        final Collection<RequestSlotMatchingStrategy.RequestSlotMatch> requestSlotMatches =
                strategy.matchRequestsAndSlots(slots, pendingRequests);

        assertThat(requestSlotMatches).hasSize(2);

        for (RequestSlotMatchingStrategy.RequestSlotMatch requestSlotMatch : requestSlotMatches) {
            assertThat(requestSlotMatch.getPendingRequest().getPreferredAllocations())
                    .contains(requestSlotMatch.getSlot().getAllocationId());
        }
    }

    /** This test ensures that new slots are matched with the advice of the pending requests. */
    @Test
    @Execution(ExecutionMode.SAME_THREAD)
    public void testNewSlotsAreMatchedWithAdvice() throws Exception {
        final PreferredAllocationRequestSlotMatchingStrategy strategy =
                PreferredAllocationRequestSlotMatchingStrategy.INSTANCE;

        final AllocationID allocationId1 = new AllocationID();
        final AllocationID allocationId2 = new AllocationID();
        final AllocationID allocationId3 = new AllocationID();
        final AllocationID allocationId4 = new AllocationID();
        final AllocationID allocationId5 = new AllocationID();
        final AllocationID allocationId6 = new AllocationID();

        LocalTaskManagerLocation localTaskManagerLocation1 = new LocalTaskManagerLocation();
        LocalTaskManagerLocation localTaskManagerLocation2 = new LocalTaskManagerLocation();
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
                                .build());

        PendingRequest slotRequest1 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(), ResourceProfile.UNKNOWN, Collections.emptyList());
        PendingRequest slotRequest2 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(), ResourceProfile.UNKNOWN, Collections.emptyList());
        PendingRequest slotRequest3 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(), ResourceProfile.UNKNOWN, Collections.emptyList());
        PendingRequest slotRequest4 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(), ResourceProfile.UNKNOWN, Collections.emptyList());
        PendingRequest slotRequest5 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(), ResourceProfile.UNKNOWN, Collections.emptyList());
        PendingRequest slotRequest6 =
                PendingRequest.createNormalRequest(
                        new SlotRequestId(), ResourceProfile.UNKNOWN, Collections.emptyList());

        final Collection<PendingRequest> pendingRequests =
                Arrays.asList(
                        slotRequest1,
                        slotRequest2,
                        slotRequest3,
                        slotRequest4,
                        slotRequest5,
                        slotRequest6);

        List<Set<SlotRequestId>> slotArrangements =
                Arrays.asList(
                        new HashSet<>(
                                Arrays.asList(
                                        slotRequest1.getSlotRequestId(),
                                        slotRequest2.getSlotRequestId(),
                                        slotRequest5.getSlotRequestId())),
                        new HashSet<>(
                                Arrays.asList(
                                        slotRequest3.getSlotRequestId(),
                                        slotRequest4.getSlotRequestId(),
                                        slotRequest6.getSlotRequestId())));

        strategy.notifySlotArrangementAdvice(slotArrangements);

        final Collection<RequestSlotMatchingStrategy.RequestSlotMatch> requestSlotMatches =
                strategy.matchRequestsAndSlots(slots, pendingRequests);
        assertThat(requestSlotMatches).hasSize(6);

        Map<TaskManagerLocation, Set<PendingRequest>> slotMatchLocation = new HashMap<>();
        for (RequestSlotMatchingStrategy.RequestSlotMatch requestSlotMatch : requestSlotMatches) {
            slotMatchLocation.compute(
                    requestSlotMatch.getSlot().getTaskManagerLocation(),
                    (key, value) -> {
                        if (value == null) {
                            return new HashSet<>(
                                    Collections.singleton(requestSlotMatch.getPendingRequest()));
                        }

                        value.add(requestSlotMatch.getPendingRequest());
                        return value;
                    });
        }

        assertThat(slotMatchLocation).hasSize(2);
        assertThat(slotMatchLocation.get(localTaskManagerLocation1)).hasSize(3);
        assertThat(slotMatchLocation.get(localTaskManagerLocation2)).hasSize(3);

        if (slotMatchLocation.get(localTaskManagerLocation1).contains(slotRequest1)) {
            assertThat(slotMatchLocation.get(localTaskManagerLocation1))
                    .containsExactlyInAnyOrder(slotRequest1, slotRequest2, slotRequest5);
            assertThat(slotMatchLocation.get(localTaskManagerLocation2))
                    .containsExactlyInAnyOrder(slotRequest3, slotRequest4, slotRequest6);
        } else {
            assertThat(slotMatchLocation.get(localTaskManagerLocation2))
                    .containsExactlyInAnyOrder(slotRequest1, slotRequest2, slotRequest5);
            assertThat(slotMatchLocation.get(localTaskManagerLocation1))
                    .containsExactlyInAnyOrder(slotRequest3, slotRequest4, slotRequest6);
        }
    }
}
