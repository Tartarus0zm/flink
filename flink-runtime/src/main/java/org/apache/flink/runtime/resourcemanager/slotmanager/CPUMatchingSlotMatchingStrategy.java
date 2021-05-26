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

package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.util.Preconditions;

import java.util.Collection;
import java.util.Comparator;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * {@link SlotMatchingStrategy} which picks the first matching slot.
 */
public enum CPUMatchingSlotMatchingStrategy implements SlotMatchingStrategy {
	INSTANCE;

	@Override
	public <T extends TaskManagerSlotInformation> Optional<T> findMatchingSlot(
		ResourceProfile requestedProfile,
		Collection<T> freeSlots,
		Function<InstanceID, Integer> numberRegisteredSlotsLookup) {
		Stream<T> potentialSlots = freeSlots.stream().filter(slot -> slot.getResourceProfile().isMatching(requestedProfile));
		if (requestedProfile.equals(ResourceProfile.UNKNOWN)) {
			return potentialSlots.max(Comparator.comparing(slot -> slot.getResourceProfile().getCpuCores().getValue()));
		}

		final Map<InstanceID, Integer> numSlotsPerTaskExecutor = freeSlots.stream()
			.collect(Collectors.groupingBy(
				TaskManagerSlotInformation::getInstanceId,
				Collectors.reducing(0, i -> 1, Integer::sum)));

		return potentialSlots.min((slot1, slot2) -> {
			int compareResource = slot1.getResourceProfile().getCpuCores().getValue()
					.compareTo(slot2.getResourceProfile().getCpuCores().getValue());
			if (compareResource != 0) {
				return compareResource;
			}
			int slot1Allocated = calculateAllocatedSlots(slot1.getInstanceId(), numberRegisteredSlotsLookup, numSlotsPerTaskExecutor);
			int slot2Allocated = calculateAllocatedSlots(slot2.getInstanceId(), numberRegisteredSlotsLookup, numSlotsPerTaskExecutor);
			return slot2Allocated - slot1Allocated;
		});
	}

	private int calculateAllocatedSlots(InstanceID instanceId, Function<? super InstanceID, Integer> numberRegisteredSlotsLookup, Map<InstanceID, Integer> numSlotsPerTaskExecutor) {
		final int numberRegisteredSlots = numberRegisteredSlotsLookup.apply(instanceId);

		Preconditions.checkArgument(numberRegisteredSlots > 0, "The TaskExecutor %s has no slots registered.", instanceId);

		final int numberFreeSlots = numSlotsPerTaskExecutor.getOrDefault(instanceId, 0);

		Preconditions.checkArgument(numberRegisteredSlots >= numberFreeSlots, "The TaskExecutor %s has fewer registered slots than free slots.", instanceId);

		return numberRegisteredSlots - numberFreeSlots;
	}
}
