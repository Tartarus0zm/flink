package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.jobmanager.scheduler.CoLocationGroupDesc;
import org.apache.flink.runtime.jobmanager.scheduler.SlotSharingGroup;
import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;
import org.apache.flink.runtime.scheduler.strategy.SchedulingTopology;

import java.util.Set;

/**
 * Strategy which determines {@link ExecutionSlotSharingGroup} for each execution vertex.
 */
interface SlotSharingStrategy {

	ExecutionSlotSharingGroup getExecutionSlotSharingGroup(
		ExecutionVertexID executionVertexId);

	Set<ExecutionSlotSharingGroup> getExecutionSlotSharingGroups();

	@FunctionalInterface
	interface Factory {
		SlotSharingStrategy create(
			SchedulingTopology topology,
			Set<SlotSharingGroup> logicalSlotSharingGroups,
			Set<CoLocationGroupDesc> coLocationGroups);
	}
}
