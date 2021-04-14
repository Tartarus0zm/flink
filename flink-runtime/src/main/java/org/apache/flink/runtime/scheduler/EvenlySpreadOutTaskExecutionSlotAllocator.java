package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.ConfigKeys;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.runtime.clusterframework.types.ResourceProfile;
import org.apache.flink.runtime.clusterframework.types.SlotProfile;
import org.apache.flink.runtime.jobmaster.LogicalSlot;
import org.apache.flink.runtime.jobmaster.SlotRequestId;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlot;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequest;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.util.FlinkException;
import org.apache.flink.util.Preconditions;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.Collectors;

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
		Configuration flinkConfig,
		PhysicalSlotProvider slotProvider,
		int numSlotsPerTaskManager,
		boolean slotWillBeOccupiedIndefinitely,
		SlotSharingStrategy slotSharingStrategy,
		SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory,
		PhysicalSlotRequestBulkChecker bulkChecker,
		Time allocationTimeout,
		Function<ExecutionVertexID, ResourceProfile> resourceProfileRetriever) {
		this.slotProvider = checkNotNull(slotProvider);
		this.numSlotsPerTaskManager = numSlotsPerTaskManager;
		this.slotWillBeOccupiedIndefinitely = slotWillBeOccupiedIndefinitely;
		this.slotSharingStrategy = checkNotNull(slotSharingStrategy);
		this.sharedSlotProfileRetrieverFactory = checkNotNull(sharedSlotProfileRetrieverFactory);
		this.bulkChecker = checkNotNull(bulkChecker);
		this.allocationTimeout = checkNotNull(allocationTimeout);
		this.resourceProfileRetriever = checkNotNull(resourceProfileRetriever);
		this.sharedSlots = new IdentityHashMap<>();
		cpuSpecResourceManagementInit(flinkConfig);
		LOG.info("enable cpu resource management strategy: {}.", slotCPUSpecRetriever != null);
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
		LinkedList<ExecutionSlotSharingGroup> deploys = new LinkedList<>(executionsByGroup.keySet());

		if (numSlotsPerTaskManager > 1) {
			Collections.sort(deploys, (e1, e2) -> e2.getExecutionVertexIds().size() - e1.getExecutionVertexIds().size());
		}

		int index = 0;
		while (!deploys.isEmpty()) {
			ExecutionSlotSharingGroup group;
			// A ESSG with more tasks and some ESSGs with less tasks will be in the same taskmanager
			if (index % numSlotsPerTaskManager == 0) {
				group = deploys.pollFirst();
			} else {
				group = deploys.pollLast();
			}

			List<ExecutionVertexID> executionIds = executionsByGroup.get(group);
			SharedSlot sharedSlot = getOrAllocateSharedSlot(group, sharedSlotProfileRetriever);

			for (ExecutionVertexID executionId : executionIds) {
				CompletableFuture<LogicalSlot> logicalSlotFuture = sharedSlot.allocateLogicalSlot(executionId);
				SlotExecutionVertexAssignment assignment = new SlotExecutionVertexAssignment(executionId, logicalSlotFuture);
				assignments.put(executionId, assignment);
			}

			index++;
		}

		return assignments;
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

	private void cpuSpecResourceManagementInit(Configuration flinkConfig) {
		boolean isEnableCPUSpecResourceManagement = flinkConfig.getBoolean(ClusterOptions.ENABLE_CPU_RESOURCE_MANAGEMENT);
		String qingtengRunnerRestDomain = flinkConfig.getString(RestOptions.QINGTENG_RUNNER_REST_DOMAIN);
		String cluster = flinkConfig.get(ClusterOptions.CLUSTER_NAME);
		String appName = System.getenv(ConfigKeys.ENV_KUAISHOU_APP_NAME);
		String envCpu = System.getenv(ConfigKeys.ENV_KUAISHOU_CPU);

		if (StringUtils.isEmpty(envCpu) ||
			StringUtils.isEmpty(qingtengRunnerRestDomain) ||
			StringUtils.isEmpty(cluster) ||
			StringUtils.isEmpty(appName) ||
			!isEnableCPUSpecResourceManagement) {
			return;
		}

		try {
			this.slotCPUSpecRetriever = new SlotCPUSpecRetriever(qingtengRunnerRestDomain, cluster, appName, envCpu, numSlotsPerTaskManager);
		} catch (Throwable t) {
			LOG.warn("CPU resource management init got Exception", t);
		}
	}
}
