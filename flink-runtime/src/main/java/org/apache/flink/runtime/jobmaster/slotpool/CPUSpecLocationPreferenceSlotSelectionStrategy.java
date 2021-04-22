package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.jobmanager.scheduler.Locality;

import javax.annotation.Nonnull;

import java.util.Collection;
import java.util.Comparator;
import java.util.Optional;
import java.util.stream.Stream;

class CPUSpecLocationPreferenceSlotSelectionStrategy extends LocationPreferenceSlotSelectionStrategy {

	@Nonnull
	@Override
	protected Optional<SlotInfoAndLocality> selectWithoutLocationPreference(@Nonnull Collection<SlotInfoAndResources> availableSlots, @Nonnull ResourceProfile resourceProfile) {
		Stream<SlotInfoAndResources> potentialSlots =
				availableSlots.stream().filter(candidate -> candidate.getRemainingResources().isMatching(resourceProfile));
		if (resourceProfile.equals(ResourceProfile.UNKNOWN)) {
			return potentialSlots
				.max(Comparator.comparing(candidate -> candidate.getRemainingResources().getCpuCores().getValue()))
				.map(candidate -> SlotInfoAndLocality.of(candidate.getSlotInfo(), Locality.UNCONSTRAINED));
		}

		return potentialSlots
				.min((slot1, slot2) -> {
					int compareResource = slot1.getRemainingResources().getCpuCores().getValue()
						.compareTo(slot2.getRemainingResources().getCpuCores().getValue());
					if (compareResource != 0) {
						return compareResource;
					}

					return Double.compare(slot2.getTaskExecutorUtilization(), slot1.getTaskExecutorUtilization());
				})
				.map(candidate -> SlotInfoAndLocality.of(candidate.getSlotInfo(), Locality.UNCONSTRAINED));
	}

	@Override
	protected double calculateCandidateScore(int localWeigh, int hostLocalWeigh, double taskExecutorUtilization) {
		return localWeigh * 10 + hostLocalWeigh;
	}
}
