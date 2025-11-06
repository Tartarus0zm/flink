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
import org.apache.flink.runtime.scheduler.ExecutionSlotSharingGroup;
import org.apache.flink.runtime.scheduler.LogicalTaskManagerDeployment;
import org.apache.flink.util.CollectionUtil;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The strategy will try to fulfill slot request with slot arrangements from slot sharing strategy.
 */
public class PreArrangementRequestSlotMatchingStrategy implements RequestSlotMatchingStrategy {
    private final Logger log = LoggerFactory.getLogger(getClass());

    private final Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment> slotArrangements =
            new HashMap<>();

    private final Map<ResourceID, LogicalTaskManagerDeployment> arrangedTaskManagerDeploymentMap =
            new HashMap<>();

    private final Set<LogicalTaskManagerDeployment> removedTaskManagerDeployments = new HashSet<>();

    private final int numSlotsPerTaskManager;

    public PreArrangementRequestSlotMatchingStrategy(int numSlotsPerTaskManager) {
        this.numSlotsPerTaskManager = numSlotsPerTaskManager;
    }

    @Override
    public Collection<RequestSlotMatch> matchRequestsAndSlots(
            Collection<? extends PhysicalSlot> slots,
            Collection<PendingRequest> pendingRequests,
            Map<ResourceID, Set<AllocationID>> slotsPerTaskExecutor) {
        HashSet<? extends PhysicalSlot> freeSlots = new HashSet<>(slots);
        final Set<PendingRequest> unmatchedPendingRequests = new HashSet<>(pendingRequests);
        final Collection<RequestSlotMatch> requestSlotMatches = new ArrayList<>();
        if (unmatchedPendingRequests.isEmpty() || freeSlots.isEmpty()) {
            return requestSlotMatches;
        }

        Map<ResourceID, List<PhysicalSlot>> physicalSlotByTM =
                freeSlots.stream()
                        .collect(
                                Collectors.groupingBy(
                                        physicalSlot ->
                                                physicalSlot
                                                        .getTaskManagerLocation()
                                                        .getResourceID()));

        Map<ResourceID, Integer> unArrangedSlotsPerTaskExecutor = new HashMap<>();
        slotsPerTaskExecutor.forEach(
                (resourceID, allocationIDs) -> {
                    if (!arrangedTaskManagerDeploymentMap.containsKey(resourceID)) {
                        unArrangedSlotsPerTaskExecutor.put(resourceID, allocationIDs.size());
                        if (!physicalSlotByTM.containsKey(resourceID)) {
                            log.error(
                                    "No free physical slot found for unarranged resource ID {}.",
                                    resourceID);
                        }
                    } else if (allocationIDs.size()
                                    > arrangedTaskManagerDeploymentMap.get(resourceID).getSize()
                            && allocationIDs.size() == numSlotsPerTaskManager) {
                        // tm1 [Free/All Slots 0/3], tm2 [Free/All Slots 2/3]. If tm1 was removed,
                        // tm2 --> [Free/All Slots 0/3]

                        LogicalTaskManagerDeployment logicalTaskManagerDeployment =
                                arrangedTaskManagerDeploymentMap.get(resourceID);
                        int needEssgNum =
                                allocationIDs.size() - logicalTaskManagerDeployment.getSize();
                        if (!removedTaskManagerDeployments.isEmpty()) {
                            LogicalTaskManagerDeployment removedTaskManagerDeployment =
                                    removedTaskManagerDeployments.iterator().next();
                            Iterator<ExecutionSlotSharingGroup> iterator =
                                    removedTaskManagerDeployment
                                            .getExecutionSlotSharingGroups()
                                            .iterator();
                            while (iterator.hasNext() && needEssgNum-- > 0) {
                                ExecutionSlotSharingGroup executionSlotSharingGroup =
                                        iterator.next();
                                logicalTaskManagerDeployment.addEssg(executionSlotSharingGroup);
                                iterator.remove();
                                slotArrangements.put(
                                        executionSlotSharingGroup, logicalTaskManagerDeployment);
                                log.info(
                                        "Move execution slot sharing group {} from old deployment {} to deployment {}.",
                                        executionSlotSharingGroup,
                                        removedTaskManagerDeployment,
                                        logicalTaskManagerDeployment);
                            }
                        } else {
                            log.error(
                                    "Found need re-arranged taskmanager {}, allocated size {}, but no removed deployment.",
                                    resourceID,
                                    allocationIDs.size());
                        }
                    }
                });

        Iterator<PendingRequest> pendingRequestIterator = unmatchedPendingRequests.iterator();
        while (pendingRequestIterator.hasNext()) {
            PendingRequest pendingRequest = pendingRequestIterator.next();
            ExecutionSlotSharingGroup executionSlotSharingGroup =
                    pendingRequest.getSlotRequestId().getExecutionSlotSharingGroup();

            if (executionSlotSharingGroup == null
                    || !slotArrangements.containsKey(executionSlotSharingGroup)) {
                log.error(
                        "Slot request {} not found execution slot sharing group.",
                        pendingRequest.getSlotRequestId());
                continue;
            }

            LogicalTaskManagerDeployment logicalTaskManagerDeployment =
                    slotArrangements.get(executionSlotSharingGroup);

            if (logicalTaskManagerDeployment.getTaskManagerId() == null
                    || !arrangedTaskManagerDeploymentMap.containsKey(
                            logicalTaskManagerDeployment.getTaskManagerId())) {
                Iterator<Map.Entry<ResourceID, Integer>> iterator =
                        unArrangedSlotsPerTaskExecutor.entrySet().iterator();
                while (iterator.hasNext()) {
                    Map.Entry<ResourceID, Integer> entry = iterator.next();
                    if (entry.getValue() == logicalTaskManagerDeployment.getSize()) {
                        if (removedTaskManagerDeployments.remove(logicalTaskManagerDeployment)) {
                            log.info(
                                    "Replace old taskmanager {} to new taskmanager {}.",
                                    logicalTaskManagerDeployment.getTaskManagerId(),
                                    entry.getKey());
                        }
                        logicalTaskManagerDeployment.setTaskManagerId(entry.getKey());
                        arrangedTaskManagerDeploymentMap.put(
                                entry.getKey(), logicalTaskManagerDeployment);
                        iterator.remove();
                        log.info(
                                "Arrange new taskmanager {} to logical taskmanager deployment {}",
                                entry.getKey(),
                                logicalTaskManagerDeployment);
                        break;
                    }
                }
            }

            if (logicalTaskManagerDeployment.getTaskManagerId() != null
                    && arrangedTaskManagerDeploymentMap.containsKey(
                            logicalTaskManagerDeployment.getTaskManagerId())) {
                PhysicalSlot physicalSlot =
                        tryMatchSlotRequest(
                                pendingRequest,
                                physicalSlotByTM,
                                logicalTaskManagerDeployment.getTaskManagerId());
                if (physicalSlot != null) {
                    RequestSlotMatch requestSlotMatch =
                            RequestSlotMatch.createFor(pendingRequest, physicalSlot);
                    requestSlotMatches.add(requestSlotMatch);
                    pendingRequestIterator.remove();
                    freeSlots.remove(physicalSlot);
                    log.info(
                            "Arrange taskManager {} for slot request {}",
                            logicalTaskManagerDeployment.getTaskManagerId(),
                            pendingRequest);
                } else {
                    log.warn(
                            "No physical slot from old task manager {} for slot request {}.",
                            logicalTaskManagerDeployment.getTaskManagerId(),
                            pendingRequest);
                }
            } else {
                if (!unArrangedSlotsPerTaskExecutor.isEmpty()) {
                    log.debug(
                            "Failed to arrange a taskmanager to deployment {} for request {}, unArrangedSlotsPerTaskExecutor {}.",
                            logicalTaskManagerDeployment,
                            pendingRequest,
                            unArrangedSlotsPerTaskExecutor);
                }
            }
        }
        return requestSlotMatches;
    }

    private PhysicalSlot tryMatchSlotRequest(
            PendingRequest pendingRequest,
            Map<ResourceID, List<PhysicalSlot>> physicalSlotByTM,
            ResourceID unArrangedTaskManager) {
        List<PhysicalSlot> physicalSlots = physicalSlotByTM.get(unArrangedTaskManager);
        if (physicalSlots == null || physicalSlots.isEmpty()) {
            log.error(
                    "No physical slot for taskManager {}, physicalSlots is empty {}",
                    unArrangedTaskManager,
                    CollectionUtil.isNullOrEmpty(physicalSlots));
            return null;
        }

        Iterator<PhysicalSlot> physicalSlotIterator = physicalSlots.iterator();
        while (physicalSlotIterator.hasNext()) {
            PhysicalSlot physicalSlot = physicalSlotIterator.next();
            if (physicalSlot.getResourceProfile().isMatching(pendingRequest.getResourceProfile())) {
                physicalSlotIterator.remove();
                return physicalSlot;
            }
        }

        return null;
    }

    @Override
    public void notifySlotArrangementAdvice(
            Map<ExecutionSlotSharingGroup, LogicalTaskManagerDeployment> slotArrangements) {
        this.slotArrangements.putAll(slotArrangements);
        if (!slotArrangements.isEmpty()) {
            log.info("Received new request slot arrangements {}", slotArrangements);
        }
    }

    @Override
    public void notifyTaskManagerReleased(ResourceID resourceID) {
        LogicalTaskManagerDeployment removedLogicalTaskManagerDeployment =
                arrangedTaskManagerDeploymentMap.remove(resourceID);
        if (removedLogicalTaskManagerDeployment.getSize() == numSlotsPerTaskManager) {
            removedTaskManagerDeployments.add(removedLogicalTaskManagerDeployment);
        } else {
            log.debug(
                    "The slots unfilled deployment {} was removed",
                    removedLogicalTaskManagerDeployment);
        }
    }

    @Override
    public String toString() {
        return PreArrangementRequestSlotMatchingStrategy.class.getSimpleName();
    }
}
