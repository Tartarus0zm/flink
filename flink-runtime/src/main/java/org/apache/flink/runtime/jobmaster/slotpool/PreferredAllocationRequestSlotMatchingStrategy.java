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

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.clusterframework.types.AllocationID;
import org.apache.flink.runtime.clusterframework.types.ResourceID;
import org.apache.flink.runtime.jobmaster.SlotRequestId;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * {@link RequestSlotMatchingStrategy} that takes the preferred allocations into account. The
 * strategy will try to fulfill the preferred allocations and if this is not possible, then it will
 * fall back to {@link SimpleRequestSlotMatchingStrategy}.
 */
public enum PreferredAllocationRequestSlotMatchingStrategy implements RequestSlotMatchingStrategy {
    INSTANCE;

    // TODO Optimize the slot arrangement to map
    private static final List<Set<SlotRequestId>> slotArrangements = new ArrayList<>();

    private static boolean slotAdvice = false;

    private static int numSlotPerTM;

    private static final Logger log =
            LoggerFactory.getLogger(PreferredAllocationRequestSlotMatchingStrategy.class);

    @Override
    public Collection<RequestSlotMatch> matchRequestsAndSlots(
            Collection<? extends PhysicalSlot> slots, Collection<PendingRequest> pendingRequests) {
        log.debug("SlotArrangements: {}", slotArrangements);
        final Collection<RequestSlotMatch> requestSlotMatches = new ArrayList<>();

        final Map<AllocationID, PhysicalSlot> freeSlots =
                slots.stream()
                        .collect(
                                Collectors.toMap(
                                        PhysicalSlot::getAllocationId, Function.identity()));

        final Map<SlotRequestId, PendingRequest> pendingRequestsWithPreferredAllocations =
                new HashMap<>();
        final Map<SlotRequestId, PendingRequest> unmatchedRequests = new HashMap<>();

        // Split requests into those that have preferred allocations and those that don't have
        for (PendingRequest pendingRequest : pendingRequests) {
            if (pendingRequest.getPreferredAllocations().isEmpty()) {
                unmatchedRequests.put(pendingRequest.getSlotRequestId(), pendingRequest);
            } else {
                pendingRequestsWithPreferredAllocations.put(
                        pendingRequest.getSlotRequestId(), pendingRequest);
            }
        }

        // Record the matched slot request ids for delete the slot arrangements
        Set<SlotRequestId> matchedSlotRequestIds = new HashSet<>();

        final Iterator<PhysicalSlot> freeSlotsIterator = freeSlots.values().iterator();
        // Match slots and pending requests based on preferred allocation
        while (freeSlotsIterator.hasNext() && !pendingRequestsWithPreferredAllocations.isEmpty()) {
            final PhysicalSlot freeSlot = freeSlotsIterator.next();

            final Iterator<PendingRequest> pendingRequestIterator =
                    pendingRequestsWithPreferredAllocations.values().iterator();

            while (pendingRequestIterator.hasNext()) {
                final PendingRequest pendingRequest = pendingRequestIterator.next();

                if (freeSlot.getResourceProfile().isMatching(pendingRequest.getResourceProfile())
                        && pendingRequest
                                .getPreferredAllocations()
                                .contains(freeSlot.getAllocationId())) {
                    requestSlotMatches.add(RequestSlotMatch.createFor(pendingRequest, freeSlot));
                    pendingRequestIterator.remove();
                    freeSlotsIterator.remove();
                    matchedSlotRequestIds.add(pendingRequest.getSlotRequestId());
                    log.info(
                            "Match slot request {} with preferred allocation {}",
                            pendingRequest,
                            freeSlot);
                    break;
                }
            }
        }

        unmatchedRequests.putAll(pendingRequestsWithPreferredAllocations);

        // Match slots and pending requests based on slotArrangements
        if (!slotArrangements.isEmpty()) {
            Map<ResourceID, List<PhysicalSlot>> physicalSlotByTM =
                    freeSlots.values().stream()
                            .collect(
                                    Collectors.groupingBy(
                                            physicalSlot ->
                                                    physicalSlot
                                                            .getTaskManagerLocation()
                                                            .getResourceID()));

            for (Map.Entry<ResourceID, List<PhysicalSlot>> entry : physicalSlotByTM.entrySet()) {
                int slotSizeTM = entry.getValue().size();
                log.info(
                        "Match slot request for TM: {}, slot size: {}", entry.getKey(), slotSizeTM);

                if (slotSizeTM != numSlotPerTM) {
                    log.warn(
                            "The slot size {} of tm {} not equals to the slot size per taskmanager {}",
                            slotSizeTM,
                            entry.getKey(),
                            numSlotPerTM);
                    continue;
                }

                Iterator<Set<SlotRequestId>> slotRequestIdByTM = slotArrangements.iterator();
                while (slotRequestIdByTM.hasNext()) {
                    Set<SlotRequestId> slotRequestIds = slotRequestIdByTM.next();
                    Map<SlotRequestId, PhysicalSlot> slotRequestMatchedMapping = new HashMap<>();
                    List<PendingRequest> slotRequestList =
                            slotRequestIds.stream()
                                    .map(unmatchedRequests::get)
                                    .filter(Objects::nonNull)
                                    .collect(Collectors.toList());

                    if (slotRequestList.size() != slotSizeTM) {
                        log.warn(
                                "The slot request size {} not equals to the slot size {} or pending requests {} of tm {}",
                                slotRequestIds.size(),
                                slotSizeTM,
                                slotRequestList.size(),
                                entry.getKey());
                        continue;
                    }

                    for (PhysicalSlot freeSlot : entry.getValue()) {
                        for (PendingRequest pendingRequest : slotRequestList) {
                            if (freeSlot.getResourceProfile()
                                    .isMatching(pendingRequest.getResourceProfile())) {
                                slotRequestMatchedMapping.put(
                                        pendingRequest.getSlotRequestId(), freeSlot);
                                slotRequestList.remove(pendingRequest);
                                break;
                            }
                        }
                    }

                    // Match success
                    if (slotRequestMatchedMapping.size() == slotSizeTM) {
                        log.info("Match success for TM: {}", entry.getKey());
                        slotRequestIds.forEach(
                                slotRequestId -> {
                                    PendingRequest pendingRequest =
                                            unmatchedRequests.remove(slotRequestId);
                                    requestSlotMatches.add(
                                            RequestSlotMatch.createFor(
                                                    pendingRequest,
                                                    slotRequestMatchedMapping.get(slotRequestId)));
                                    freeSlots.remove(
                                            slotRequestMatchedMapping
                                                    .get(slotRequestId)
                                                    .getAllocationId());
                                });
                        slotRequestIdByTM.remove();
                        break;
                    }
                }
            }
        }

        if (!slotAdvice && !freeSlots.isEmpty() && !unmatchedRequests.isEmpty()) {
            Collection<RequestSlotMatch> simpleRequestSlotMatches =
                    SimpleRequestSlotMatchingStrategy.INSTANCE.matchRequestsAndSlots(
                            freeSlots.values(), unmatchedRequests.values());

            if (!simpleRequestSlotMatches.isEmpty()) {
                matchedSlotRequestIds.addAll(
                        simpleRequestSlotMatches.stream()
                                .map(
                                        requestSlotMatch ->
                                                requestSlotMatch
                                                        .getPendingRequest()
                                                        .getSlotRequestId())
                                .collect(Collectors.toSet()));
            }

            log.debug(
                    "SimpleRequestSlotMatchingStrategy match {}",
                    simpleRequestSlotMatches.stream()
                            .map(
                                    requestSlotMatch ->
                                            new Tuple2<>(
                                                    requestSlotMatch.getSlot(),
                                                    requestSlotMatch.getPendingRequest()))
                            .collect(Collectors.toList()));
            requestSlotMatches.addAll(simpleRequestSlotMatches);
        }

        if (!slotArrangements.isEmpty() && !matchedSlotRequestIds.isEmpty()) {
            removeMatchedSlotArrangements(matchedSlotRequestIds);
        }

        return requestSlotMatches;
    }

    private static void removeMatchedSlotArrangements(Set<SlotRequestId> matchedSlotRequestIds) {
        slotArrangements.removeIf(
                slotRequestIds -> {
                    for (SlotRequestId matchedSlotRequestId : matchedSlotRequestIds) {
                        if (slotRequestIds.contains(matchedSlotRequestId)) {
                            return true;
                        }
                    }
                    return false;
                });
    }

    @Override
    public void notifySlotArrangementAdvice(List<Set<SlotRequestId>> slotArrangement) {
        slotArrangements.addAll(slotArrangement);
        if (!slotArrangements.isEmpty()) {
            numSlotPerTM = slotArrangement.get(0).size();
            slotAdvice = true;
        }
    }

    @Override
    public void notifyDeleteSlotArrangementAdvice(Set<SlotRequestId> slotArrangement) {
        removeMatchedSlotArrangements(slotArrangement);
    }

    @Override
    public void notifySlotAdvice(boolean slotAdvice) {
        PreferredAllocationRequestSlotMatchingStrategy.slotAdvice = slotAdvice;
    }

    @Override
    public String toString() {
        return PreferredAllocationRequestSlotMatchingStrategy.class.getSimpleName();
    }
}
