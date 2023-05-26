package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlot;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.messages.Acknowledge;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.MathUtils;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Allocates {@link LogicalSlot}s from physical shared slots.
 *
 * <p>The allocator maintains a shared slot for each ExecutionSlotSharingGroup.
 * It allocates a physical slot for the shared slot and then allocates logical slots from it for scheduled tasks.
 * The physical slot is lazily allocated for a shared slot, upon any hosted subtask asking for the shared slot.
 * Each subsequent sharing subtask allocates a logical slot from the existing shared slot. The shared/physical slot
 * can be released only if all the requested logical slots are released or canceled.
 */
public class EvenlySpreadOutTaskExecutionSlotAllocator implements ExecutionSlotAllocator {

	private static final Logger LOG = LoggerFactory.getLogger(EvenlySpreadOutTaskExecutionSlotAllocator.class);

	private final PhysicalSlotProvider slotProvider;

	private final int numSlotsPerTaskManager;

	private final boolean slotWillBeOccupiedIndefinitely;

	private final SlotSharingStrategy slotSharingStrategy;

	private final Map<ExecutionSlotSharingGroup, SharedSlot> sharedSlots;

	private final SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory;

	private final PhysicalSlotRequestBulkChecker bulkChecker;

	private final Time allocationTimeout;

	private final Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever;

	private SlotCPUSpecRetriever slotCPUSpecRetriever;

	EvenlySpreadOutTaskExecutionSlotAllocator(
		PhysicalSlotProvider slotProvider,
		int numSlotsPerTaskManager,
		boolean slotWillBeOccupiedIndefinitely,
		SlotSharingStrategy slotSharingStrategy,
		SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory,
		PhysicalSlotRequestBulkChecker bulkChecker,
		Time allocationTimeout,
		Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever,
		@Nullable SlotCPUSpecRetriever slotCPUSpecRetriever) {
		checkArgument(numSlotsPerTaskManager > 0, "numSlotsPerTaskManager must be greater than 0");

		this.slotProvider = checkNotNull(slotProvider);
		this.numSlotsPerTaskManager = numSlotsPerTaskManager;
		this.slotWillBeOccupiedIndefinitely = slotWillBeOccupiedIndefinitely;
		this.slotSharingStrategy = checkNotNull(slotSharingStrategy);
		this.sharedSlotProfileRetrieverFactory = checkNotNull(sharedSlotProfileRetrieverFactory);
		this.bulkChecker = checkNotNull(bulkChecker);
		this.allocationTimeout = checkNotNull(allocationTimeout);
		this.resourceProfileRetriever = checkNotNull(resourceProfileRetriever);
		this.sharedSlots = new IdentityHashMap<>();
		this.slotCPUSpecRetriever = slotCPUSpecRetriever;

		LOG.info("Enable cpu resource management strategy: {}.", slotCPUSpecRetriever != null);
	}

	public PhysicalSlotProvider getSlotProvider() {
		return slotProvider;
	}

	@Override
	public List<SlotExecutionVertexAssignment> allocateSlotsFor(
		List<ExecutionVertexSchedulingRequirements> executionVertexSchedulingRequirements) {
			List<ExecutionVertexID> executionVertexIds = executionVertexSchedulingRequirements
				.stream()
				.map(ExecutionVertexSchedulingRequirements::getExecutionVertexId)
				.collect(Collectors.toList());

			SharedSlotProfileRetriever sharedSlotProfileRetriever = sharedSlotProfileRetrieverFactory
				.createFromBulk(new HashSet<>(executionVertexIds));

			Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup = executionVertexIds
				.stream()
				.collect(Collectors.groupingBy(
					slotSharingStrategy::getExecutionSlotSharingGroup, LinkedHashMap::new, Collectors.toList()));

			Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments =
				allocateLogicalSlotsFromSharedSlots(sharedSlotProfileRetriever, executionsByGroup);

			bulkChecker.schedulePendingRequestBulkTimeoutCheck(createBulk(executionsByGroup), allocationTimeout);
			LOG.info("Finished allocateSlotsForExecutionVertexes by CompletableFuture.");
			return executionVertexIds.stream().map(assignments::get).collect(Collectors.toList());
	}

	@Override
	public void cancel(ExecutionVertexID executionVertexId) {
		cancelLogicalSlotRequest(executionVertexId, null);
	}

	@Override
	public CompletableFuture<Void> stop() {
		throw new UnsupportedOperationException();
	}

	private void cancelLogicalSlotRequest(ExecutionVertexID executionVertexId, Throwable cause) {
		ExecutionSlotSharingGroup executionSlotSharingGroup =
			slotSharingStrategy.getExecutionSlotSharingGroup(executionVertexId);
		checkNotNull(
			executionSlotSharingGroup,
			"There is no ExecutionSlotSharingGroup for ExecutionVertexID " + executionVertexId);
		SharedSlot slot = sharedSlots.get(executionSlotSharingGroup);
		if (slot != null) {
			slot.cancelLogicalSlotRequest(executionVertexId, cause);
		} else {
			LOG.debug("There is no SharedSlot for ExecutionSlotSharingGroup of ExecutionVertexID {}", executionVertexId);
		}
	}

	// try best to make the number of tasks balance in different taskmanagers with multiple slots
	private Map<ExecutionVertexID, SlotExecutionVertexAssignment> allocateLogicalSlotsFromSharedSlots(
		SharedSlotProfileRetriever sharedSlotProfileRetriever,
		Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup) {

		Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments = new HashMap<>();
		List<ExecutionSlotSharingGroup> deploys = new ArrayList<>(executionsByGroup.keySet());

		if (numSlotsPerTaskManager > 1) {
			Collections.sort(deploys, (e1, e2) -> e2.getExecutionVertexIds().size() - e1.getExecutionVertexIds().size());
		}

		for (ExecutionSlotSharingGroup group: getSlotSharingGroupsInOrder(deploys)) {
			List<ExecutionVertexID> executionIds = executionsByGroup.get(group);
			SharedSlot sharedSlot = getOrAllocateSharedSlot(group, sharedSlotProfileRetriever);

			for (ExecutionVertexID executionId : executionIds) {
				CompletableFuture<LogicalSlot> logicalSlotFuture = sharedSlot.allocateLogicalSlot(executionId);
				SlotExecutionVertexAssignment assignment = new SlotExecutionVertexAssignment(executionId, logicalSlotFuture);
				assignments.put(executionId, assignment);
			}
		}

		LOG.info("Finish allocateLogicalSlotsFromSharedSlots.");

		return assignments;
	}

	private List<ExecutionSlotSharingGroup> getSlotSharingGroupsInOrder(
		List<ExecutionSlotSharingGroup> slotSharingGroups) {
		if (slotCPUSpecRetriever != null) {
			return slotSharingGroups;
		} else {
			List<ExecutionSlotSharingGroup> sharingGroupsInLastTM = selectSlotSharingGroupsInLastTMIfFreeSlotsExist(slotSharingGroups);
			List<List<ExecutionSlotSharingGroup>> slotSharingGroupsByTM = getSlotSharingGroupForBalance(slotSharingGroups);
			if (sharingGroupsInLastTM.size() > 0) {
				slotSharingGroupsByTM.add(sharingGroupsInLastTM);
			}

			List<ExecutionSlotSharingGroup> result = new ArrayList<>();
			for (int index = 0; index < slotSharingGroupsByTM.size(); ++index) {
				for (ExecutionSlotSharingGroup group: slotSharingGroupsByTM.get(index)) {
					group.getExecutionVertexIds().size();
					result.add(group);
				}
			}
			return result;
		}
	}

	// If free slots exist, all the taskManagers are used fully but the last.
	// We select SlotSharingGroups for the last taskManager in this case.
	// Select the first one which has the most vertexes and then the ones from the tail to make its vertex size medium.
	// This is not perfect but simple and good in most cases.
	private List<ExecutionSlotSharingGroup> selectSlotSharingGroupsInLastTMIfFreeSlotsExist(
		List<ExecutionSlotSharingGroup> slotSharingGroups) {
		List<ExecutionSlotSharingGroup> sharingGroupsInLastTM = new ArrayList<>();
		if (slotSharingGroups.size() % numSlotsPerTaskManager != 0) {
			int occupySlotNumInLastTM = slotSharingGroups.size() - slotSharingGroups.size() / numSlotsPerTaskManager * numSlotsPerTaskManager;

			sharingGroupsInLastTM.add(slotSharingGroups.remove(0));
			occupySlotNumInLastTM--;

			while (occupySlotNumInLastTM-- > 0) {
				sharingGroupsInLastTM.add(slotSharingGroups.remove(slotSharingGroups.size() - 1));
			}

		}
		return sharingGroupsInLastTM;
	}

	private List<List<ExecutionSlotSharingGroup>> getSlotSharingGroupForBalance(
		List<ExecutionSlotSharingGroup> slotSharingGroups) {
		int taskManagerNum = MathUtils.divideRoundUp(slotSharingGroups.size(), numSlotsPerTaskManager);
		List<List<ExecutionSlotSharingGroup>> slotSharingGroupsByTM = new ArrayList<>();
		for (int i = 0; i < taskManagerNum; ++i) {
			slotSharingGroupsByTM.add(new ArrayList<>());
		}

		int slotSharingGroupIndex = 0;
		int taskManagerIndex = 0;
		boolean forward = true;
		while (slotSharingGroupIndex < slotSharingGroups.size()) {
			ExecutionSlotSharingGroup group = slotSharingGroups.get(slotSharingGroupIndex++);
			slotSharingGroupsByTM.get(taskManagerIndex).add(group);
			LOG.debug("Add slotSharingGroup with {} vertexes to the TaskManager {}.",
				group.getExecutionVertexIds().size(), taskManagerIndex);

			if (forward && taskManagerIndex == taskManagerNum - 1) {
				forward = false;
			} else if (!forward && taskManagerIndex == 0) {
				forward = true;
			} else {
				taskManagerIndex = forward ? taskManagerIndex + 1 : taskManagerIndex - 1;
			}
		}

		return slotSharingGroupsByTM;
	}

	private SharedSlot getOrAllocateSharedSlot(
		ExecutionSlotSharingGroup executionSlotSharingGroup,
		SharedSlotProfileRetriever sharedSlotProfileRetriever) {
		return sharedSlots
			.computeIfAbsent(executionSlotSharingGroup, group -> {
				SlotRequestId physicalSlotRequestId = new SlotRequestId();
				ResourceProfile physicalSlotResourceProfile = getPhysicalSlotResourceProfile(group);
				SlotProfile slotProfile = sharedSlotProfileRetriever.getSlotProfile(group, physicalSlotResourceProfile);
				PhysicalSlotRequest physicalSlotRequest =
					new PhysicalSlotRequest(physicalSlotRequestId, slotProfile, slotWillBeOccupiedIndefinitely);
				CompletableFuture<PhysicalSlot> physicalSlotFuture = slotProvider
					.allocatePhysicalSlot(physicalSlotRequest)
					.thenApply(PhysicalSlotRequest.Result::getPhysicalSlot);
				return new SharedSlot(
					physicalSlotRequestId,
					physicalSlotResourceProfile,
					group,
					physicalSlotFuture,
					slotWillBeOccupiedIndefinitely,
					this::releaseSharedSlot);
			});
	}

	private void releaseSharedSlot(ExecutionSlotSharingGroup executionSlotSharingGroup) {
		SharedSlot slot = sharedSlots.remove(executionSlotSharingGroup);
		Preconditions.checkNotNull(slot);
		Preconditions.checkState(
			slot.isEmpty(),
			"Trying to remove a shared slot with physical request id %s which has assigned logical slots",
			slot.getPhysicalSlotRequestId());
		slotProvider.cancelSlotRequest(
			slot.getPhysicalSlotRequestId(),
			new FlinkException("Slot is being returned from EvenlySpreadOutTaskExecutionSlotAllocator."));
	}

	private ResourceProfile getPhysicalSlotResourceProfile(ExecutionSlotSharingGroup executionSlotSharingGroup) {
		if (slotCPUSpecRetriever == null) {
			// default resource strategy with UNKNOWN ResourceProfile
			return executionSlotSharingGroup
				.getExecutionVertexIds()
				.stream()
				.reduce(ResourceProfile.ZERO, (r, e) -> r.merge(resourceProfileRetriever.apply(e)), ResourceProfile::merge);
		} else {
			return slotCPUSpecRetriever.getPhysicalSlotResourceProfile(executionSlotSharingGroup);
		}
	}

	private SharingPhysicalSlotRequestBulk createBulk(Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executions) {
		Map<ExecutionSlotSharingGroup, ResourceProfile> pendingRequests = executions
			.keySet()
			.stream()
			.collect(Collectors.toMap(
				group -> group,
				group -> sharedSlots.get(group).getPhysicalSlotResourceProfile()
			));
		SharingPhysicalSlotRequestBulk bulk = new SharingPhysicalSlotRequestBulk(
			executions,
			pendingRequests,
			this::cancelLogicalSlotRequest);
		registerPhysicalSlotRequestBulkCallbacks(executions.keySet(), bulk);
		return bulk;
	}

	private void registerPhysicalSlotRequestBulkCallbacks(
		Iterable<ExecutionSlotSharingGroup> executions,
		SharingPhysicalSlotRequestBulk bulk) {
		for (ExecutionSlotSharingGroup group : executions) {
			CompletableFuture<PhysicalSlot> slotContextFuture = sharedSlots.get(group).getSlotContextFuture();
			slotContextFuture.thenAccept(physicalSlot -> bulk.markFulfilled(group, physicalSlot.getAllocationId()));
			slotContextFuture.exceptionally(t -> {
				// clear the bulk to stop the fulfillability check
				bulk.clearPendingRequests();
				return null;
			});
		}
	}
	@Override
	public CompletableFuture<Acknowledge> allocateRedundantSlots(int number) {
		return slotProvider.allocateRedundantSlots(number);
	}
}
