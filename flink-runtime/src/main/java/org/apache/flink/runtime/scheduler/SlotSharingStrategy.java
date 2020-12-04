package org.apache.flink.runtime.scheduler;

import org.apache.flink.runtime.scheduler.strategy.ExecutionVertexID;

import java.util.Set;

/**
 * Strategy which determines {@link ExecutionSlotSharingGroup} for each execution vertex.
 */
interface SlotSharingStrategy {

	ExecutionSlotSharingGroup getExecutionSlotSharingGroup(
		ExecutionVertexID executionVertexId);

	Set<ExecutionSlotSharingGroup> getExecutionSlotSharingGroups();
}
