package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.ConfigKeys;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.scheduler.SharedSlotProfileRetriever.SharedSlotProfileRetrieverFactory;

/**
 * Factory for {@link EvenlySpreadOutTaskExecutionSlotAllocator}.
 */
public class EvenlySpreadOutTaskExecutionSlotAllocatorFactory implements ExecutionSlotAllocatorFactory {

	private final Configuration flinkConfig;

	private final JobGraph jobGraph;

	private final PhysicalSlotProvider slotProvider;

	private final boolean slotWillBeOccupiedIndefinitely;

	private final PhysicalSlotRequestBulkChecker bulkChecker;

	private final Time allocationTimeout;

	EvenlySpreadOutTaskExecutionSlotAllocatorFactory(
		Configuration flinkConfig,
		JobGraph jobGraph,
		PhysicalSlotProvider slotProvider,
		boolean slotWillBeOccupiedIndefinitely,
		PhysicalSlotRequestBulkChecker bulkChecker,
		Time allocationTimeout) {
		this.flinkConfig = flinkConfig;
		this.jobGraph = jobGraph;
		this.slotProvider = slotProvider;
		this.slotWillBeOccupiedIndefinitely = slotWillBeOccupiedIndefinitely;
		this.bulkChecker = bulkChecker;
		this.allocationTimeout = allocationTimeout;
	}

	@Override
	public ExecutionSlotAllocator createInstance(final ExecutionSlotAllocationContext context) {
		SlotSharingStrategy slotSharingStrategy = new TaskBalanceSlotSharingStrategy(
			context.getSchedulingTopology(),
			context.getLogicalSlotSharingGroups(),
			context.getCoLocationGroups());
		SyncPreferredLocationsRetriever preferredLocationsRetriever =
			new DefaultSyncPreferredLocationsRetriever(context, context);
		SharedSlotProfileRetrieverFactory sharedSlotProfileRetrieverFactory = new MergingSharedSlotProfileRetrieverFactory(
			preferredLocationsRetriever,
			context::getPriorAllocationId);
		int numSlotsPerTaskManager = flinkConfig.getInteger(TaskManagerOptions.NUM_TASK_SLOTS);
		return new EvenlySpreadOutTaskExecutionSlotAllocator(
			slotProvider,
			numSlotsPerTaskManager,
			slotWillBeOccupiedIndefinitely,
			slotSharingStrategy,
			sharedSlotProfileRetrieverFactory,
			bulkChecker,
			allocationTimeout,
			context::getResourceProfile,
			createSlotCPUSpecRetriever(numSlotsPerTaskManager));
	}

	private SlotCPUSpecRetriever createSlotCPUSpecRetriever(int numSlotsPerTaskManager) {
		if (!ClusterOptions.isCPUSpecResourceManagementEnabled(flinkConfig)) {
			return null;
		}

		String qingtengRunnerRestDomain = flinkConfig.getString(RestOptions.QINGTENG_RUNNER_REST_DOMAIN);
		String cluster = flinkConfig.get(ClusterOptions.CLUSTER_NAME);
		String appName = System.getenv(ConfigKeys.ENV_KUAISHOU_APP_NAME);
		String envCpu = System.getenv(ConfigKeys.ENV_KUAISHOU_CPU);
		int defaultParallelism = flinkConfig.get(CoreOptions.DEFAULT_PARALLELISM);

		return new SlotCPUSpecRetriever(
				jobGraph,
				qingtengRunnerRestDomain,
				cluster,
				appName,
				envCpu,
				defaultParallelism,
				numSlotsPerTaskManager);
	}
}
