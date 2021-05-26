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

import org.apache.flink.api.common.resources.CPUResource;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.concurrent.ScheduledExecutor;
import org.apache.flink.runtime.resourcemanager.AllocateResourceResult;
import org.apache.flink.runtime.resourcemanager.WorkerResourceSpec;
import org.apache.flink.runtime.resourcemanager.exceptions.ResourceManagerException;
import org.apache.flink.runtime.resourcemanager.exceptions.UnfulfillableSlotRequestException;
import org.apache.flink.util.MathUtils;
import org.apache.flink.util.OptionalConsumer;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Implementation of {@link SlotManager}.
 */
public class CPUSpecSlotManager extends SlotManagerImpl {

	private static final Logger LOG = LoggerFactory.getLogger(CPUSpecSlotManager.class);

	public CPUSpecSlotManager(
		ScheduledExecutor scheduledExecutor,
		SlotManagerConfiguration slotManagerConfiguration) {

		super(scheduledExecutor,
			slotManagerConfiguration,
			new LinkedHashMap<>(16),
			false);
	}

	@Override
	public Map<WorkerResourceSpec, Integer> getRequiredResources() {
		Map<ResourceProfile, Integer> pendingResourceProfiles = pendingSlots.values().stream()
			.map(PendingTaskManagerSlot::getResourceProfile)
			.collect(Collectors.groupingBy(Function.identity(), Collectors.summingInt(e -> 1)));

		Map<WorkerResourceSpec, Integer> requiredResources = new HashMap<>();
		for (Map.Entry<ResourceProfile, Integer> pendingResourceProfile : pendingResourceProfiles.entrySet()) {
			int pendingWorkerNum = MathUtils.divideRoundUp(pendingResourceProfile.getValue(), numSlotsPerWorker);

			WorkerResourceSpec workerResourceSpec = generateWorkerResourceSpec(pendingResourceProfile.getKey(), numSlotsPerWorker);
			requiredResources.put(workerResourceSpec, pendingWorkerNum);
		}

		return requiredResources;
	}

	private void removePendingTaskManagerSlotsBecauseOfPreRequest() {
		Iterator<TaskManagerSlotId> pendingSlotIterator = pendingSlots.keySet().iterator();
		for (int i = 0; i < numSlotsPerWorker; i++) {
			if (pendingSlotIterator.hasNext()) {
				pendingSlotIterator.next();
				pendingSlotIterator.remove();
			}
		}
		LOG.info("Remove pending TaskManager slots because of pre-request, current pending slots {}", pendingSlots.size());
	}

	// ---------------------------------------------------------------------------------------------
	// Behaviour methods
	// ---------------------------------------------------------------------------------------------

	/**
	 * Finds a matching slot request for a given resource profile. If there is no such request,
	 * the method returns null.
	 *
	 * <p>Note: If you want to change the behaviour of the slot manager wrt slot allocation and
	 * request fulfillment, then you should override this method.
	 *
	 * @param slotResourceProfile defining the resources of an available slot
	 * @return A matching slot request which can be deployed in a slot with the given resource
	 * profile. Null if there is no such slot request pending.
	 */
	@Override
	protected PendingSlotRequest findMatchingRequest(ResourceProfile slotResourceProfile) {
		PendingSlotRequest maxPendingSlotRequest = null;
		for (PendingSlotRequest pendingSlotRequest : pendingSlotRequests.values()) {
			if (!pendingSlotRequest.isAssigned() &&
				pendingSlotRequest.getResourceProfile().equals(ResourceProfile.UNKNOWN) &&
				slotResourceProfile.equals(defaultSlotResourceProfile)) {
				return pendingSlotRequest;
			}

			if (!pendingSlotRequest.isAssigned() && slotResourceProfile.isMatching(pendingSlotRequest.getResourceProfile())) {
				if (maxPendingSlotRequest != null &&
					pendingSlotRequest.getResourceProfile().getCpuCores().getValue().compareTo(
						maxPendingSlotRequest.getResourceProfile().getCpuCores().getValue()) > 0) {
					maxPendingSlotRequest = pendingSlotRequest;
				} else {
					maxPendingSlotRequest = pendingSlotRequest;
				}
			}
		}
		return maxPendingSlotRequest;
	}

	// ---------------------------------------------------------------------------------------------
	// Internal slot operations
	// ---------------------------------------------------------------------------------------------

	@Override
	protected void fulfillPendingSlotRequestWithPendingTaskManagerSlot(PendingSlotRequest pendingSlotRequest) throws ResourceManagerException {
		ResourceProfile resourceProfile = pendingSlotRequest.getResourceProfile();
		Optional<PendingTaskManagerSlot> pendingTaskManagerSlotOptional = findFreeMatchingPendingTaskManagerSlot(resourceProfile);

		if (!pendingTaskManagerSlotOptional.isPresent()) {
			pendingTaskManagerSlotOptional = allocateResource(resourceProfile);
		}

		OptionalConsumer.of(pendingTaskManagerSlotOptional)
			.ifPresent(pendingTaskManagerSlot -> assignPendingTaskManagerSlot(pendingSlotRequest, pendingTaskManagerSlot))
			.ifNotPresent(() -> {
				// request can not be fulfilled by any free slot or pending slot that can be allocated,
				// check whether it can be fulfilled by allocated slots
				if (failUnfulfillableRequest && !isFulfillableByRegisteredSlots(pendingSlotRequest.getResourceProfile())) {
					throw new UnfulfillableSlotRequestException(pendingSlotRequest.getAllocationId(), pendingSlotRequest.getResourceProfile());
				}
			});
	}

	@Override
	protected Optional<PendingTaskManagerSlot> findFreeMatchingPendingTaskManagerSlot(ResourceProfile requiredResourceProfile) {
		if (requiredResourceProfile.equals(ResourceProfile.UNKNOWN)) {
			for (PendingTaskManagerSlot pendingTaskManagerSlot : pendingSlots.values()) {
				if (pendingTaskManagerSlot.getAssignedPendingSlotRequest() == null &&
					pendingTaskManagerSlot.getResourceProfile().equals(defaultSlotResourceProfile)) {
					return Optional.of(pendingTaskManagerSlot);
				}
			}
		}

		return pendingSlots.values().stream()
			.filter(pendingTaskManagerSlot -> pendingTaskManagerSlot.getAssignedPendingSlotRequest() == null &&
				pendingTaskManagerSlot.getResourceProfile().isCPUEqualAndMemoryMatching(requiredResourceProfile))
			.findFirst();
	}

	@Override
	protected Optional<PendingTaskManagerSlot> allocateResource(ResourceProfile requestedSlotResourceProfile) {
		if (!defaultSlotResourceProfile.isMatching(requestedSlotResourceProfile)) {
			// requested resource profile is unfulfillable
			return Optional.empty();
		}

		final WorkerResourceSpec localWorkerResourceSpec;
		final ResourceProfile localSlotResourceProfile;

		if (requestedSlotResourceProfile.equals(ResourceProfile.UNKNOWN)) {
			localWorkerResourceSpec = defaultWorkerResourceSpec;
			localSlotResourceProfile = defaultSlotResourceProfile;
		} else {
			localWorkerResourceSpec = generateWorkerResourceSpec(requestedSlotResourceProfile, numSlotsPerWorker);
			localSlotResourceProfile = generateSpecificSlotResourceProfile(localWorkerResourceSpec, requestedSlotResourceProfile.getCpuCores(), numSlotsPerWorker);
		}

		AllocateResourceResult allocateResourceResult = resourceActions.allocateResource(localWorkerResourceSpec, null);

		if (allocateResourceResult == AllocateResourceResult.FAILED) {
			// resource cannot be allocated
			return Optional.empty();
		}

		PendingTaskManagerSlot pendingTaskManagerSlot = null;
		for (int i = 0; i < numSlotsPerWorker; ++i) {
			pendingTaskManagerSlot = new PendingTaskManagerSlot(localSlotResourceProfile);
			pendingSlots.put(pendingTaskManagerSlot.getTaskManagerSlotId(), pendingTaskManagerSlot);
		}

		if (allocateResourceResult == AllocateResourceResult.PRE_ALLOCATE) {
			removePendingTaskManagerSlotsBecauseOfPreRequest();
		}

		return Optional.of(Preconditions.checkNotNull(pendingTaskManagerSlot,
			"At least one pending slot should be created."));
	}

	private ResourceProfile generateSpecificSlotResourceProfile(WorkerResourceSpec workerResourceSpec, CPUResource cpuResource, int numSlotsPerWorker) {
		return  ResourceProfile.newBuilder()
			.setCpuCores(cpuResource)
			.setTaskHeapMemory(workerResourceSpec.getTaskHeapSize().divide(numSlotsPerWorker))
			.setTaskOffHeapMemory(workerResourceSpec.getTaskOffHeapSize().divide(numSlotsPerWorker))
			.setManagedMemory(workerResourceSpec.getManagedMemSize().divide(numSlotsPerWorker))
			.setNetworkMemory(workerResourceSpec.getNetworkMemSize().divide(numSlotsPerWorker))
			.build();
	}

	private WorkerResourceSpec generateWorkerResourceSpec(ResourceProfile resourceProfile, int numSlotsPerWorker) {
//		LOG.info("generateWorkerResourceSpec oc1: {}, oc2: {}, cpu: {}",
//			resourceProfile.getCpuCores().getValue().doubleValue(),
//			resourceProfile.getCpuCores().multiply(numSlotsPerWorker).getValue().doubleValue(),
//			resourceProfile.getCpuCores().multiply(numSlotsPerWorker).getValue().
//			setScale(1, BigDecimal.ROUND_HALF_EVEN).doubleValue());

		return new WorkerResourceSpec.Builder()
			.setCpuCores(resourceProfile.getCpuCores().multiply(numSlotsPerWorker).getValue().
				setScale(0, BigDecimal.ROUND_UP).doubleValue())
			.setTaskHeapMemoryMB(defaultWorkerResourceSpec.getTaskHeapSize())
			.setTaskOffHeapMemoryMB(defaultWorkerResourceSpec.getTaskOffHeapSize())
			.setNetworkMemoryMB(defaultWorkerResourceSpec.getNetworkMemSize())
			.setManagedMemoryMB(defaultWorkerResourceSpec.getManagedMemSize())
			.build();
	}
}
