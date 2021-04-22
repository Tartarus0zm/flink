package org.apache.flink.runtime.scheduler;

import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.ClusterOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.runtime.concurrent.ComponentMainThreadExecutor;
import org.apache.flink.runtime.executiongraph.SlotProviderStrategy;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.ScheduleMode;
import org.apache.flink.runtime.jobmaster.slotpool.LocationPreferenceSlotSelectionStrategy;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProvider;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotProviderImpl;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkChecker;
import org.apache.flink.runtime.jobmaster.slotpool.PhysicalSlotRequestBulkCheckerImpl;
import org.apache.flink.runtime.jobmaster.slotpool.PreviousAllocationSlotSelectionStrategy;
import org.apache.flink.runtime.jobmaster.slotpool.Scheduler;
import org.apache.flink.runtime.jobmaster.slotpool.SchedulerImpl;
import org.apache.flink.runtime.jobmaster.slotpool.SlotPool;
import org.apache.flink.runtime.jobmaster.slotpool.SlotSelectionStrategy;
import org.apache.flink.runtime.scheduler.strategy.EagerSchedulingStrategy;
import org.apache.flink.runtime.scheduler.strategy.LazyFromSourcesSchedulingStrategy;
import org.apache.flink.runtime.scheduler.strategy.SchedulingStrategyFactory;
import org.apache.flink.util.clock.SystemClock;

import org.slf4j.Logger;

import java.util.function.Consumer;

/**
 * Components to create a {@link DefaultScheduler} which depends on the
 * configured {@link JobManagerOptions#SCHEDULING_STRATEGY}.
 */
public class DefaultSchedulerComponents {

	private static final String LEGACY_SCHEDULING = "legacy";
	private static final String TASK_BALANCE_SCHEDULING = "task-balance";

	private final SchedulingStrategyFactory schedulingStrategyFactory;
	private final Consumer<ComponentMainThreadExecutor> startUpAction;
	private final ExecutionSlotAllocatorFactory allocatorFactory;

	private DefaultSchedulerComponents(
		final SchedulingStrategyFactory schedulingStrategyFactory,
		final Consumer<ComponentMainThreadExecutor> startUpAction,
		final ExecutionSlotAllocatorFactory allocatorFactory) {

		this.schedulingStrategyFactory = schedulingStrategyFactory;
		this.startUpAction = startUpAction;
		this.allocatorFactory = allocatorFactory;
	}

	SchedulingStrategyFactory getSchedulingStrategyFactory() {
		return schedulingStrategyFactory;
	}

	Consumer<ComponentMainThreadExecutor> getStartUpAction() {
		return startUpAction;
	}

	ExecutionSlotAllocatorFactory getAllocatorFactory() {
		return allocatorFactory;
	}

	static DefaultSchedulerComponents createSchedulerComponents(
		final Logger log,
		final JobGraph jobGraph,
		final Configuration jobMasterConfiguration,
		final SlotPool slotPool,
		final Time slotRequestTimeout) {

		final ScheduleMode scheduleMode = jobGraph.getScheduleMode();
		final String schedulingStrategy = jobMasterConfiguration.getString(JobManagerOptions.SCHEDULING_STRATEGY);
		log.info("Using scheduling strategy {} for creating scheduler components.", schedulingStrategy);
		switch (schedulingStrategy) {
			case TASK_BALANCE_SCHEDULING:
				return createTaskBalanceSchedulerComponents(
					log,
					jobGraph,
					scheduleMode,
					jobMasterConfiguration,
					slotPool,
					slotRequestTimeout);
			case LEGACY_SCHEDULING:
				return createLegacySchedulerComponents(
					log,
					scheduleMode,
					jobMasterConfiguration,
					slotPool,
					slotRequestTimeout);
			default:
				throw new IllegalStateException("Unsupported scheduling strategy " + schedulingStrategy);
		}
	}

	private static DefaultSchedulerComponents createLegacySchedulerComponents(
		final Logger log,
		final ScheduleMode scheduleMode,
		final Configuration jobMasterConfiguration,
		final SlotPool slotPool,
		final Time slotRequestTimeout) {

		final SlotSelectionStrategy slotSelectionStrategy = selectSlotSelectionStrategy(jobMasterConfiguration);
		log.info("slot selection strategy {}", slotSelectionStrategy.getClass().getSimpleName());
		final Scheduler scheduler = new SchedulerImpl(slotSelectionStrategy, slotPool);
		final SlotProviderStrategy slotProviderStrategy = SlotProviderStrategy.from(
			scheduleMode,
			scheduler,
			slotRequestTimeout);
		return new DefaultSchedulerComponents(
			createLegacySchedulingStrategyFactory(scheduleMode),
			scheduler::start,
			new DefaultExecutionSlotAllocatorFactory(slotProviderStrategy));
	}

	private static SchedulingStrategyFactory createLegacySchedulingStrategyFactory(final ScheduleMode scheduleMode) {
		switch (scheduleMode) {
			case EAGER:
				return new EagerSchedulingStrategy.Factory();
			case LAZY_FROM_SOURCES_WITH_BATCH_SLOT_REQUEST:
			case LAZY_FROM_SOURCES:
				return new LazyFromSourcesSchedulingStrategy.Factory();
			default:
				throw new IllegalStateException("Unsupported schedule mode " + scheduleMode);
		}
	}

	private static DefaultSchedulerComponents createTaskBalanceSchedulerComponents(
		final Logger log,
		final JobGraph jobGraph,
		final ScheduleMode scheduleMode,
		final Configuration jobMasterConfiguration,
		final SlotPool slotPool,
		final Time slotRequestTimeout) {

		final SlotSelectionStrategy slotSelectionStrategy = selectSlotSelectionStrategy(jobMasterConfiguration);
		log.info("slot selection strategy {}", slotSelectionStrategy.getClass().getSimpleName());
		final PhysicalSlotRequestBulkChecker bulkChecker = PhysicalSlotRequestBulkCheckerImpl
			.createFromSlotPool(slotPool, SystemClock.getInstance());
		final PhysicalSlotProvider physicalSlotProvider = new PhysicalSlotProviderImpl(slotSelectionStrategy, slotPool);
		final ExecutionSlotAllocatorFactory allocatorFactory = new EvenlySpreadOutTaskExecutionSlotAllocatorFactory(
			jobMasterConfiguration,
			jobGraph,
			physicalSlotProvider,
			scheduleMode != ScheduleMode.LAZY_FROM_SOURCES_WITH_BATCH_SLOT_REQUEST,
			bulkChecker,
			slotRequestTimeout);
		return new DefaultSchedulerComponents(
			createLegacySchedulingStrategyFactory(scheduleMode),
			bulkChecker::start,
			allocatorFactory);
	}

	public static SlotSelectionStrategy selectSlotSelectionStrategy(final Configuration configuration) {
		final boolean evenlySpreadOutSlots = configuration.getBoolean(ClusterOptions.EVENLY_SPREAD_OUT_SLOTS_STRATEGY);

		final SlotSelectionStrategy locationPreferenceSlotSelectionStrategy;

		locationPreferenceSlotSelectionStrategy = evenlySpreadOutSlots ?
			LocationPreferenceSlotSelectionStrategy.createEvenlySpreadOut() :
			LocationPreferenceSlotSelectionStrategy.createDefault();

		if (ClusterOptions.isCPUSpecResourceManagementEnabled(configuration)) {
			return PreviousAllocationSlotSelectionStrategy.create(LocationPreferenceSlotSelectionStrategy.createCPUSpec());
		} else if (configuration.getBoolean(CheckpointingOptions.LOCAL_RECOVERY)) {
			return PreviousAllocationSlotSelectionStrategy.create(locationPreferenceSlotSelectionStrategy);
		} else {
			return locationPreferenceSlotSelectionStrategy;
		}
	}
}

