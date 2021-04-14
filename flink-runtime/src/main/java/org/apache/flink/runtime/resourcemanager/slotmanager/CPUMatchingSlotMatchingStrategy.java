package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.InstanceID;

import java.util.Collection;
import java.util.Comparator;
import java.util.Optional;
import java.util.function.Function;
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

		return potentialSlots.min(Comparator.comparing(slot -> slot.getResourceProfile().getCpuCores().getValue()));
	}
}
