package org.apache.flink.runtime.jobmaster.slotpool;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.messages.Acknowledge;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * The provider serves physical slot requests.
 */
public class PhysicalSlotProviderImpl implements PhysicalSlotProvider {
	private static final Logger LOG = LoggerFactory.getLogger(PhysicalSlotProviderImpl.class);

	private final SlotSelectionStrategy slotSelectionStrategy;

	private final SlotPool slotPool;

	public PhysicalSlotProviderImpl(SlotSelectionStrategy slotSelectionStrategy, SlotPool slotPool) {
		this.slotSelectionStrategy = checkNotNull(slotSelectionStrategy);
		this.slotPool = checkNotNull(slotPool);
		slotPool.disableBatchSlotRequestTimeoutCheck();
	}

	@Override
	public SlotProvider asSlotProvider() {
		return new SchedulerImpl(slotSelectionStrategy, slotPool);
	}

	@Override
	public CompletableFuture<PhysicalSlotRequest.Result> allocatePhysicalSlot(PhysicalSlotRequest physicalSlotRequest) {
		SlotRequestId slotRequestId = physicalSlotRequest.getSlotRequestId();
		SlotProfile slotProfile = physicalSlotRequest.getSlotProfile();
		ResourceProfile resourceProfile = slotProfile.getPhysicalSlotResourceProfile();

		Optional<PhysicalSlot> availablePhysicalSlot = tryAllocateFromAvailable(slotRequestId, slotProfile);

		LOG.info("Received slot request [{}] with resource requirements: {}. SlotPool has availablePhysicalSlot: {}.",
			slotRequestId, resourceProfile, availablePhysicalSlot.isPresent());

		CompletableFuture<PhysicalSlot> slotFuture;
		slotFuture = availablePhysicalSlot
			.map(CompletableFuture::completedFuture)
			.orElseGet(() -> requestNewSlot(
				slotRequestId,
				resourceProfile,
				physicalSlotRequest.willSlotBeOccupiedIndefinitely()));

		return slotFuture.thenApply(physicalSlot -> new PhysicalSlotRequest.Result(slotRequestId, physicalSlot));
	}

	private Optional<PhysicalSlot> tryAllocateFromAvailable(SlotRequestId slotRequestId, SlotProfile slotProfile) {
		Collection<SlotSelectionStrategy.SlotInfoAndResources> slotInfoList =
			slotPool.getAvailableSlotsInformation()
				.stream()
				.map(SlotSelectionStrategy.SlotInfoAndResources::fromSingleSlot)
				.collect(Collectors.toList());

		Optional<SlotSelectionStrategy.SlotInfoAndLocality> selectedAvailableSlot =
			slotSelectionStrategy.selectBestSlotForProfile(slotInfoList, slotProfile);

		return selectedAvailableSlot.flatMap(
			slotInfoAndLocality -> slotPool.allocateAvailableSlot(
				slotRequestId,
				slotInfoAndLocality.getSlotInfo().getAllocationId())
		);
	}

	private CompletableFuture<PhysicalSlot> requestNewSlot(
		SlotRequestId slotRequestId,
		ResourceProfile resourceProfile,
		boolean willSlotBeOccupiedIndefinitely) {
		if (willSlotBeOccupiedIndefinitely) {
			return slotPool.requestNewAllocatedSlot(slotRequestId, resourceProfile, null);
		} else {
			return slotPool.requestNewAllocatedBatchSlot(slotRequestId, resourceProfile);
		}
	}

	@Override
	public void cancelSlotRequest(SlotRequestId slotRequestId, Throwable cause) {
		slotPool.releaseSlot(slotRequestId, cause);
	}

	@Override
	public CompletableFuture<Acknowledge> allocateRedundantSlots(int number) {
		return slotPool.allocateRedundantSlots(number);
	}
}
