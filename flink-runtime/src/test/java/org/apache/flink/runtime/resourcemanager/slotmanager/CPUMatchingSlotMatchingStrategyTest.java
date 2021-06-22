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
	private final InstanceID instanceId1 = new InstanceID();
	private final InstanceID instanceId2 = new InstanceID();
	private final InstanceID instanceId3 = new InstanceID();
	private final InstanceID instanceId4 = new InstanceID();
	private final InstanceID instanceId5 = new InstanceID();

	private Collection<TestingTaskManagerSlotInformation> registeredSlots = null;
	private Collection<TestingTaskManagerSlotInformation> freeSlots = null;

	private TestingTaskManagerSlotInformation taskManagerSlotInformation2;
	private TestingTaskManagerSlotInformation taskManagerSlotInformation5;

	@Before
	public void setup() {
		final ResourceProfile resourceProfile1 = ResourceProfile.fromResources(1 , 40);
		final ResourceProfile resourceProfile2 = ResourceProfile.fromResources(3 , 40);
		final ResourceProfile resourceProfile3 = ResourceProfile.fromResources(4 , 40);
		final ResourceProfile resourceProfile4 = ResourceProfile.fromResources(5 , 40);

		taskManagerSlotInformation2 = TestingTaskManagerSlotInformation.newBuilder()
			.setInstanceId(instanceId2)
			.setResourceProfile(resourceProfile2)
			.build();

		taskManagerSlotInformation5 = TestingTaskManagerSlotInformation.newBuilder()
			.setInstanceId(instanceId5)
			.setResourceProfile(resourceProfile4)
			.build();

		registeredSlots = Arrays.asList(
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId1)
				.setResourceProfile(resourceProfile1)
				.build(),
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId1)
				.setResourceProfile(resourceProfile1)
				.build(),
			taskManagerSlotInformation2,
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId3)
				.setResourceProfile(resourceProfile3)
				.build(),
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId3)
				.setResourceProfile(resourceProfile3)
				.build(),
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId4)
				.setResourceProfile(resourceProfile3)
				.build(),
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId4)
				.setResourceProfile(resourceProfile3)
				.build(),
			taskManagerSlotInformation5);

		freeSlots = Arrays.asList(
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId1)
				.setResourceProfile(resourceProfile1)
				.build(),
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId1)
				.setResourceProfile(resourceProfile1)
				.build(),
			taskManagerSlotInformation2,
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId3)
				.setResourceProfile(resourceProfile3)
				.build(),
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId3)
				.setResourceProfile(resourceProfile3)
				.build(),
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId4)
				.setResourceProfile(resourceProfile3)
				.build(),
			taskManagerSlotInformation5);
	}

	@Test
	public void findMatchingSlot_withFulfillableRequest_returnsFulfillingSlot() {
		final ResourceProfile requestedProfile = ResourceProfile.fromResources(3 , 40);
		final TestingTaskManagerSlotInformation requestedProfileSlotInformation =
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId2)
				.setResourceProfile(requestedProfile)
				.build();

		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			requestedProfileSlotInformation.getResourceProfile(),
			freeSlots,
			countSlotsPerInstance(registeredSlots));

		assertTrue(optionalMatchingSlot.isPresent());
		assertEquals(optionalMatchingSlot.get().getResourceProfile(), requestedProfileSlotInformation.getResourceProfile());
	}

	@Test
	public void findMatchingSlot_withFulfillableRequest_returnsClosestMatchingSlot() {
		final ResourceProfile requestedProfile = ResourceProfile.fromResources(2 , 40);
		final TestingTaskManagerSlotInformation requestedProfileSlotInformation =
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId2)
				.setResourceProfile(requestedProfile)
				.build();

		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			requestedProfileSlotInformation.getResourceProfile(),
			freeSlots,
			countSlotsPerInstance(registeredSlots));

		assertTrue(optionalMatchingSlot.isPresent());
		assertEquals(optionalMatchingSlot.get().getResourceProfile(), taskManagerSlotInformation2.getResourceProfile());
	}

	@Test
	public void findMatchingSlot_withFulfillableRequest_returnsFulfillingSlotInHighUtilizationTaskManger() {
		final ResourceProfile requestedProfile = ResourceProfile.fromResources(4 , 40);
		final TestingTaskManagerSlotInformation requestedProfileSlotInformation =
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId4)
				.setResourceProfile(requestedProfile)
				.build();

		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			requestedProfileSlotInformation.getResourceProfile(),
			freeSlots,
			countSlotsPerInstance(registeredSlots));

		assertTrue(optionalMatchingSlot.isPresent());
		assertEquals(optionalMatchingSlot.get().getResourceProfile(), requestedProfileSlotInformation.getResourceProfile());
		assertEquals(optionalMatchingSlot.get().getInstanceId(), requestedProfileSlotInformation.getInstanceId());
	}

	@Test
	public void findMatchingSlot_withFulfillableRequest_returnsLargestSlot() {
		final ResourceProfile requestedProfile = ResourceProfile.UNKNOWN;
		final TestingTaskManagerSlotInformation requestedProfileSlotInformation =
			TestingTaskManagerSlotInformation.newBuilder()
				.setInstanceId(instanceId2)
				.setResourceProfile(requestedProfile)
				.build();

		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			requestedProfileSlotInformation.getResourceProfile(),
			freeSlots,
			countSlotsPerInstance(registeredSlots));

		assertTrue(optionalMatchingSlot.isPresent());
		assertEquals(optionalMatchingSlot.get().getResourceProfile(), taskManagerSlotInformation5.getResourceProfile());
	}

	@Test
	public void findMatchingSlot_withUnfulfillableRequest_returnsEmptyResult() {
		final Optional<TestingTaskManagerSlotInformation> optionalMatchingSlot = CPUMatchingSlotMatchingStrategy.INSTANCE.findMatchingSlot(
			ResourceProfile.fromResources(Double.MAX_VALUE, Integer.MAX_VALUE),
			freeSlots,
			countSlotsPerInstance(freeSlots));

		assertFalse(optionalMatchingSlot.isPresent());
	}

	private Function<InstanceID, Integer> countSlotsPerInstance(Collection<? extends TestingTaskManagerSlotInformation> registeredSlots) {
		return currentInstanceId -> (int) registeredSlots.stream().filter(slot -> slot.getInstanceId().equals(currentInstanceId)).count();
	}
}
