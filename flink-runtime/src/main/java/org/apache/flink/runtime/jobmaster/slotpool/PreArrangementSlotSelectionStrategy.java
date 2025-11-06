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
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.jobmanager.scheduler.Locality;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Optional;

/**
 * This class implements a {@link SlotSelectionStrategy} that is based on previous allocations and
 * no fallback strategy. support match pending request like {@link
 * PreArrangementRequestSlotMatchingStrategy} in the future.
 */
public class PreArrangementSlotSelectionStrategy implements SlotSelectionStrategy {

    private final Logger log = LoggerFactory.getLogger(getClass());

    @Override
    public Optional<SlotInfoAndLocality> selectBestSlotForProfile(
            FreeSlotInfoTracker freeSlotInfoTracker, SlotProfile slotProfile) {
        log.debug("Select best slot for profile {}.", slotProfile);
        Collection<AllocationID> priorAllocations = slotProfile.getPreferredAllocations();

        // First, if there was a prior allocation try to schedule to the same/old slot
        if (!priorAllocations.isEmpty()) {
            for (AllocationID availableSlot : freeSlotInfoTracker.getAvailableSlots()) {
                if (priorAllocations.contains(availableSlot)) {
                    return Optional.of(
                            SlotInfoAndLocality.of(
                                    freeSlotInfoTracker.getSlotInfo(availableSlot),
                                    Locality.LOCAL));
                }
            }
        }

        log.info(
                "Slot advice is enabled but no previous allocation found for profile {}.",
                slotProfile);
        // TODO Select slot by slot arrangements.
        return Optional.empty();
    }
}
