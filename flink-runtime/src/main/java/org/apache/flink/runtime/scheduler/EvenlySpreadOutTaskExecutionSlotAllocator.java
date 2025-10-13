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

package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.jobmaster.slotpool.RequestSlotMatchingStrategy;
import org.apache.flink.runtime.scheduler.SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.MathUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.apache.flink.util.Preconditions.checkArgument;

/** Allocates {@link LogicalSlot}s evenly from physical shared slots. */
public class EvenlySpreadOutTaskExecutionSlotAllocator extends SlotSharingExecutionSlotAllocator {

    private static final Logger LOG =
            LoggerFactory.getLogger(EvenlySpreadOutTaskExecutionSlotAllocator.class);
    private final int numSlotsPerTaskManager;

    EvenlySpreadOutTaskExecutionSlotAllocator(
            PhysicalSlotProvider slotProvider,
            boolean slotWillBeOccupiedIndefinitely,
            SlotSharingStrategy slotSharingStrategy,
            SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory,
            PhysicalSlotRequestBulkChecker bulkChecker,
            Time allocationTimeout,
            Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever,
            int numSlotsPerTaskManager,
            RequestSlotMatchingStrategy requestSlotMatchingStrategy,
            ComponentMainThreadExecutor mainThreadExecutor) {
        super(
                slotProvider,
                slotWillBeOccupiedIndefinitely,
                slotSharingStrategy,
                sharedSlotProfileRetrieverFactory,
                bulkChecker,
                allocationTimeout,
                resourceProfileRetriever,
                requestSlotMatchingStrategy,
                mainThreadExecutor);
        checkArgument(numSlotsPerTaskManager > 0, "numSlotsPerTaskManager must be greater than 0");

        this.numSlotsPerTaskManager = numSlotsPerTaskManager;
    }

    // try best to make the number of tasks balance in different taskmanagers with multiple slots
    @Override
    protected Map<ExecutionVertexID, SlotExecutionVertexAssignment>
            allocateLogicalSlotsFromSharedSlots(
                    Map<ExecutionSlotSharingGroup, SharedSlot> slots,
                    Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup) {
        Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments = new HashMap<>();
        List<ExecutionSlotSharingGroup> deploys = new ArrayList<>(executionsByGroup.keySet());

        if (numSlotsPerTaskManager > 1) {
            Collections.sort(
                    deploys,
                    (e1, e2) ->
                            e2.getExecutionVertexIds().size() - e1.getExecutionVertexIds().size());
        }

        for (ExecutionSlotSharingGroup group : getSlotSharingGroupsInOrder(deploys)) {
            List<ExecutionVertexID> executionIds = executionsByGroup.get(group);
            for (ExecutionVertexID executionId : executionIds) {
                CompletableFuture<LogicalSlot> logicalSlotFuture =
                        slots.get(group).allocateLogicalSlot(executionId);
                SlotExecutionVertexAssignment assignment =
                        new SlotExecutionVertexAssignment(executionId, logicalSlotFuture);
                assignments.put(executionId, assignment);
            }
        }

        LOG.info("Finish allocateLogicalSlotsFromSharedSlots.");

        return assignments;
    }

    private List<ExecutionSlotSharingGroup> getSlotSharingGroupsInOrder(
            List<ExecutionSlotSharingGroup> slotSharingGroups) {
        List<ExecutionSlotSharingGroup> sharingGroupsInLastTM =
                selectSlotSharingGroupsInLastTMIfFreeSlotsExist(slotSharingGroups);
        List<List<ExecutionSlotSharingGroup>> slotSharingGroupsByTM =
                getSlotSharingGroupForBalance(slotSharingGroups);
        if (sharingGroupsInLastTM.size() > 0) {
            slotSharingGroupsByTM.add(sharingGroupsInLastTM);
        }

        List<ExecutionSlotSharingGroup> result = new ArrayList<>();
        for (int index = 0; index < slotSharingGroupsByTM.size(); ++index) {
            int vertexNumber = 0;
            for (ExecutionSlotSharingGroup group : slotSharingGroupsByTM.get(index)) {
                vertexNumber += group.getExecutionVertexIds().size();
                result.add(group);
            }
            LOG.info("TaskManager {} has {} vertexes.", index, vertexNumber);
        }
        return result;
    }

    // If free slots exist, all the taskManagers are used fully but the last.
    // We select SlotSharingGroups for the last taskManager in this case.
    // Select the first one which has the most vertexes and then the ones from the tail to make its
    // vertex size medium.
    // This is not perfect but simple and good in most cases.
    private List<ExecutionSlotSharingGroup> selectSlotSharingGroupsInLastTMIfFreeSlotsExist(
            List<ExecutionSlotSharingGroup> slotSharingGroups) {
        List<ExecutionSlotSharingGroup> sharingGroupsInLastTM = new ArrayList<>();
        if (slotSharingGroups.size() % numSlotsPerTaskManager != 0) {
            int occupySlotNumInLastTM =
                    slotSharingGroups.size()
                            - slotSharingGroups.size()
                                    / numSlotsPerTaskManager
                                    * numSlotsPerTaskManager;

            sharingGroupsInLastTM.add(slotSharingGroups.remove(0));
            occupySlotNumInLastTM--;

            while (occupySlotNumInLastTM-- > 0) {
                sharingGroupsInLastTM.add(slotSharingGroups.remove(slotSharingGroups.size() - 1));
            }
        }
        return sharingGroupsInLastTM;
    }

    private List<List<ExecutionSlotSharingGroup>> getSlotSharingGroupForBalance(
            List<ExecutionSlotSharingGroup> slotSharingGroups) {
        int taskManagerNum =
                MathUtils.divideRoundUp(slotSharingGroups.size(), numSlotsPerTaskManager);
        List<List<ExecutionSlotSharingGroup>> slotSharingGroupsByTM = new ArrayList<>();
        for (int i = 0; i < taskManagerNum; ++i) {
            slotSharingGroupsByTM.add(new ArrayList<>());
        }

        int slotSharingGroupIndex = 0;
        int taskManagerIndex = 0;
        boolean forward = true;
        while (slotSharingGroupIndex < slotSharingGroups.size()) {
            ExecutionSlotSharingGroup group = slotSharingGroups.get(slotSharingGroupIndex++);
            slotSharingGroupsByTM.get(taskManagerIndex).add(group);
            LOG.debug(
                    "Add slotSharingGroup with {} vertexes to the TaskManager {}.",
                    group.getExecutionVertexIds().size(),
                    taskManagerIndex);

            if (forward && taskManagerIndex == taskManagerNum - 1) {
                forward = false;
            } else if (!forward && taskManagerIndex == 0) {
                forward = true;
            } else {
                taskManagerIndex = forward ? taskManagerIndex + 1 : taskManagerIndex - 1;
            }
        }

        return slotSharingGroupsByTM;
    }

    @Override
    protected void releaseSharedSlot(ExecutionSlotSharingGroup executionSlotSharingGroup) {
        releaseSharedSlot(
                executionSlotSharingGroup,
                new FlinkException(
                        "Slot is being returned from EvenlySpreadOutTaskExecutionSlotAllocator."));
    }
}
