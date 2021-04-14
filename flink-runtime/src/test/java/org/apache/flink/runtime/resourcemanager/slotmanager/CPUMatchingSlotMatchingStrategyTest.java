package org.apache.flink.runtime.resourcemanager.slotmanager;

import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.instance.InstanceID;
import org.apache.flink.util.TestLogger;

import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;
import java.util.Collection;
import java.util.Optional;
import java.util.function.Function;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertEquals;

/**
 * Tests for the {@link CPUMatchingSlotMatchingStrategyTest}.
 */
public class CPUMatchingSlotMatchingStrategyTest extends TestLogger {
	private final InstanceID instanceId = new InstanceID();

	private Collection<TestingTaskManagerSlotInformation> freeSlots = null;

	private TestingTaskManagerSlotInformation taskManagerSlotInformation2;
	private TestingTaskManagerSlotInformation taskManagerSlotInformation4;

	@Before
	public void setup() {
		final ResourceProfile resourceProfile1 = ResourceProfile.fromResources(1 , 40);
		final ResourceProfile resourceProfile2 = ResourceProfile.fromResources(3 , 40);
		final ResourceProfile resourceProfile3 = ResourceProfile.fromResources(4 , 40);
		final ResourceProfile resourceProfile4 = ResourceProfile.fromResources(5 , 40);

		taskManagerSlotInformation2 = TestingTaskManagerSlotInformation.newBuilder()
			.setInstanceId(instanceId)
			.setResourceProfile(resourceProfile2)
			.build();

		taskManagerSlotInformation4 = TestingTaskManagerSlotInformation.newBuilder()
			.setInstanceId(instanceId)
			.setResourceProfile(resourceProfile4)
			.build();

		freeSlots = Arrays.asList(
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId)
				.setResourceProfile(resourceProfile1)
				.build(),
			taskManagerSlotInformation2,
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId)
				.setResourceProfile(resourceProfile3)
				.build(),
			taskManagerSlotInformation4);
	}

	@Test
	public void findMatchingSlot_withFulfillableRequest_returnsFulfillingSlot() {
		final ResourceProfile requestedProfile = ResourceProfile.fromResources(3 , 40);
		final TestingTaskManagerSlotInformation requestedProfileSlotInformation =
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId)
				.setResourceProfile(requestedProfile)
				.build();

		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			requestedProfileSlotInformation.getResourceProfile(),
			freeSlots,
			countSlotsPerInstance(freeSlots));

		assertTrue(optionalMatchingSlot.isPresent());
		assertEquals(optionalMatchingSlot.get().getResourceProfile(), requestedProfileSlotInformation.getResourceProfile());
	}

	@Test
	public void findMatchingSlot_withFulfillableRequest_returnsClosingSlot() {
		final ResourceProfile requestedProfile = ResourceProfile.fromResources(2 , 40);
		final TestingTaskManagerSlotInformation requestedProfileSlotInformation =
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId)
				.setResourceProfile(requestedProfile)
				.build();

		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			requestedProfileSlotInformation.getResourceProfile(),
			freeSlots,
			countSlotsPerInstance(freeSlots));

		assertTrue(optionalMatchingSlot.isPresent());
		assertEquals(optionalMatchingSlot.get().getResourceProfile(), taskManagerSlotInformation2.getResourceProfile());
	}

	@Test
	public void findMatchingSlot_withFulfillableRequest_returnsLargestSlot() {
		final ResourceProfile requestedProfile = ResourceProfile.UNKNOWN;
		final TestingTaskManagerSlotInformation requestedProfileSlotInformation =
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId)
				.setResourceProfile(requestedProfile)
				.build();

		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			requestedProfileSlotInformation.getResourceProfile(),
			freeSlots,
			countSlotsPerInstance(freeSlots));

		assertTrue(optionalMatchingSlot.isPresent());
		assertEquals(optionalMatchingSlot.get().getResourceProfile(), taskManagerSlotInformation4.getResourceProfile());
	}

	@Test
	public void findMatchingSlot_withUnfulfillableRequest_returnsEmptyResult() {
		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			ResourceProfile.fromResources(Double.MAX_VALUE, Integer.MAX_VALUE),
			freeSlots,
			countSlotsPerInstance(freeSlots));

		assertFalse(optionalMatchingSlot.isPresent());
	}

	private Function<InstanceID, Integer> countSlotsPerInstance(Collection<? extends TestingTaskManagerSlotInformation> freeSlots) {
		return currentInstanceId -> (int) freeSlots.stream().filter(slot -> slot.getInstanceId().equals(currentInstanceId)).count();
	}
}
